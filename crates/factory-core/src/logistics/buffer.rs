//! Buffer trait for unified push/pull operations on item storage.

use crate::logistics::Stack;
use factory_types::ItemType;

/// A buffer that can receive and emit stacks of items.
///
/// This trait abstracts over different buffer implementations (belt connections,
/// storage containers, etc.) to provide a unified interface for moving items.
///
/// Implementations may have different internal representations and optimizations,
/// but all support the core operations of pushing items in and pulling stacks out.
pub trait Buffer {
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

/// A sink that receives stacks from a belt (belt output endpoint).
///
/// Implementors include `BufferedInputConnection` and `Storage`. This trait
/// provides a unified interface for belt draining operations, eliminating the
/// need for match-based dispatch on endpoint types.
pub trait BeltSink {
    /// Returns how many copies of this stack can be accepted.
    ///
    /// The stack should have `multiplicity=1` to query single-stack acceptance.
    /// The returned value indicates how many such stacks the sink can receive.
    fn max_acceptable_stacks(&self, stack: &Stack) -> u32;

    /// Accepts a stack (possibly with `multiplicity > 1`).
    ///
    /// Returns `true` if the entire stack was accepted, `false` otherwise.
    fn accept_stack(&mut self, stack: &Stack) -> bool;
}

/// A source that provides stacks to a belt (belt input endpoint).
///
/// Implementors include `BufferedOutputConnection` and `Storage`. This trait
/// provides a unified interface for belt filling operations, eliminating the
/// need for match-based dispatch on endpoint types.
pub trait BeltSource {
    /// Returns `true` if there are items available to pull.
    fn has_items(&self) -> bool;

    /// Pulls up to `max_stacks` from the source for belt insertion.
    ///
    /// Returns stacks suitable for appending to a belt. Each stack may have
    /// `multiplicity > 1` for efficient batch representation.
    fn pull_for_belt(&mut self, max_stacks: u32) -> Vec<Stack>;
}
