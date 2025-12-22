//! Buffer trait for unified push/pull operations on item storage.

use crate::logistics::Stack;
use crate::types::ItemType;

/// A buffer that can receive and emit stacks of items.
///
/// This trait abstracts over different buffer implementations (belt connections,
/// storage containers, etc.) to provide a unified interface for moving items.
///
/// Implementations may have different internal representations and optimizations,
/// but all support the core operations of pushing items in and pulling stacks out.
pub trait Buffer {
    /// Returns `true` if the buffer contains no items.
    fn buffer_is_empty(&self) -> bool;

    /// Returns the item type currently at the pull position, if any.
    ///
    /// For single-type buffers, this is the type of all items.
    /// For multi-type buffers, this is the type that would be pulled next.
    fn buffer_current_type(&self) -> Option<ItemType>;

    /// Pushes items into the buffer.
    ///
    /// Returns the number of items that could not be stored (due to capacity limits
    /// or type restrictions).
    fn buffer_push(&mut self, item_type: ItemType, item_count: u16) -> u16;

    /// Pulls items from the buffer as stacks.
    ///
    /// Extracts up to `max_stacks` stacks, each with up to `stack_size` items.
    /// Each stack is homogeneous (single item type). If a buffer slot is depleted
    /// mid-request, a partial stack is emitted before moving to the next slot.
    ///
    /// Returns a vector of stacks ready for transport.
    fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<Stack>;
}
