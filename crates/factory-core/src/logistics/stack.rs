use std::sync::{Arc, RwLock};

use factory_types::ItemType;

/// Represents a single stack of homogeneous items.
///
/// This is a simple stack without multiplicity - it always represents
/// exactly one stack of items. For belt operations that need to represent
/// multiple identical stacks efficiently, use `MultiStack` instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stack {
    /// Item identifier representing the type in this stack.
    pub item_type: ItemType,
    /// How many items are contained in this stack.
    pub item_count: u16,
}

impl Stack {
    /// Creates a new stack for the given item type with the provided quantity.
    pub fn new(item_type: ItemType, item_count: u16) -> Self {
        Self {
            item_type,
            item_count,
        }
    }

    /// Returns `true` if the stack holds no items.
    pub fn is_empty(&self) -> bool {
        self.item_count == 0
    }
}

/// Represents multiple identical stacks of homogeneous items.
///
/// This type is used for efficient batch representation on belts, where
/// many identical stacks can be represented as a single `MultiStack` with
/// a `multiplicity` field instead of storing each stack separately.
#[derive(Debug, Clone, Copy)]
pub struct MultiStack {
    /// Item identifier representing the type in this stack.
    pub item_type: ItemType,
    /// How many items are contained in each stack instance.
    pub item_count: u16,
    /// How many identical stacks are represented by this entry.
    pub multiplicity: u32,
}

impl MultiStack {
    /// Creates a new multi-stack for the given item type with the provided quantity.
    ///
    /// The multiplicity defaults to 1.
    pub fn new(item_type: ItemType, item_count: u16) -> Self {
        Self {
            item_type,
            item_count,
            multiplicity: 1,
        }
    }

    /// Creates a new multi-stack with an explicit multiplicity.
    pub fn with_multiplicity(item_type: ItemType, item_count: u16, multiplicity: u32) -> Self {
        Self {
            item_type,
            item_count,
            multiplicity,
        }
    }

    /// Returns `true` if the stack holds no items.
    pub fn is_empty(&self) -> bool {
        self.item_count == 0
    }

    /// Converts this MultiStack to a simple Stack.
    ///
    /// This collapses all instances into a single stack by multiplying
    /// item_count by multiplicity. If the result would overflow u16,
    /// it saturates at u16::MAX.
    pub fn to_stack(&self) -> Stack {
        let total = self.item_count as u32 * self.multiplicity;
        debug_assert!(
            total <= u16::MAX as u32,
            "MultiStack::to_stack() overflow: {} items * {} multiplicity = {} exceeds u16::MAX",
            self.item_count,
            self.multiplicity,
            total
        );
        Stack {
            item_type: self.item_type,
            item_count: total.min(u16::MAX as u32) as u16,
        }
    }
}

impl PartialEq for MultiStack {
    fn eq(&self, other: &Self) -> bool {
        // Note: We intentionally do NOT compare multiplicity here.
        // This is semantic equality - two multi-stacks are "the same kind" if they have
        // the same item_type and item_count, regardless of multiplicity.
        // This is used for belt merging logic and other operations.
        // For full equality including multiplicity, compare all fields manually.
        self.item_type == other.item_type && self.item_count == other.item_count
    }
}

impl Eq for MultiStack {}

impl From<Stack> for MultiStack {
    fn from(stack: Stack) -> Self {
        MultiStack {
            item_type: stack.item_type,
            item_count: stack.item_count,
            multiplicity: 1,
        }
    }
}

/// Configuration for output stack sizes on belts.
///
/// Controls how many items are batched into a single stack when buffers
/// and storages emit items onto belts. Shared via `Arc<RwLock<StackSizeConfig>>`
/// so callers can update in one place and all holders see the change.
///
/// Per-item overrides are stored in a `Vec` for cache-efficient linear scan.
/// The override list is designed to stay small — ideally under ~64 bytes (~16 entries)
/// so the scan fits within a single cache line.
///
/// Individual entities can override this via a local `output_stack_size_override`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StackSizeConfig {
    default: u16,
    per_item: Vec<(ItemType, u16)>,
}

impl StackSizeConfig {
    /// Creates a new config with the given default stack size and no per-item overrides.
    pub fn new(default: u16) -> Self {
        debug_assert!(default > 0, "default stack size must be non-zero");
        Self {
            default,
            per_item: Vec::new(),
        }
    }

    /// Returns a new shared default config (stack size = 1, no overrides).
    pub fn default_shared() -> Arc<RwLock<StackSizeConfig>> {
        Arc::new(RwLock::new(Self::default()))
    }

    /// Returns the stack size for the given item type.
    ///
    /// Returns the per-item override if one is set, otherwise the default.
    #[inline]
    pub fn get(&self, item_type: ItemType) -> u16 {
        for &(ty, size) in &self.per_item {
            if ty == item_type {
                return size;
            }
        }
        self.default
    }

    /// Returns the default stack size.
    pub fn default_size(&self) -> u16 {
        self.default
    }

    /// Sets the default stack size used for items without a per-item override.
    pub fn set_default(&mut self, size: u16) {
        debug_assert!(size > 0, "default stack size must be non-zero");
        self.default = size;
    }

    /// Sets a per-item stack size override. Upserts by linear scan.
    pub fn set_for_item(&mut self, item_type: ItemType, size: u16) {
        debug_assert!(size > 0, "per-item stack size must be non-zero");
        for entry in &mut self.per_item {
            if entry.0 == item_type {
                entry.1 = size;
                return;
            }
        }
        self.per_item.push((item_type, size));
    }

    /// Removes a per-item stack size override, reverting to the default.
    pub fn remove_for_item(&mut self, item_type: ItemType) {
        if let Some(idx) = self.per_item.iter().position(|&(ty, _)| ty == item_type) {
            self.per_item.swap_remove(idx);
        }
    }
}

impl Default for StackSizeConfig {
    fn default() -> Self {
        Self::new(1)
    }
}
