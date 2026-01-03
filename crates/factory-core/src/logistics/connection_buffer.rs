//! Unified connection buffer storage for all belt endpoint connections.
//!
//! This module provides a centralized SoA storage for connection buffers,
//! eliminating the M×N borrow complexity in endpoint resolution and enabling
//! future parallel belt execution.
//!
//! # Buffer Types
//!
//! Three buffer variants with different semantics:
//! - **Router**: Single-stack passthrough (0 or 1 stack), works as both sink and source
//! - **Input**: Batching accumulator with item limit, BeltSink only (factory/station inputs)
//! - **Output**: Batching accumulator with output stack size, BeltSource only (factory/station outputs)
//!
//! # Usage
//!
//! Edges store `BufferRef` which points either to the buffer arrays or to Storage (special case).
//! Endpoint resolution becomes a simple index lookup instead of 25+ match arms.

use crate::logistics::Stack;
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::buffered_connection::{BufferedInputConnection, BufferedOutputConnection};
use crate::logistics::router::RouterBuffer;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_types::{ItemType, StorageId};

/// Unique identifier for a connection buffer in the buffer arrays.
///
/// Uses generational indexing for safe slot reuse after removal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ConnectionBufferId {
    /// Slot index into the buffer arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl ConnectionBufferId {
    /// Creates a new buffer ID.
    pub fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the index as usize for array access.
    #[inline]
    pub fn idx(&self) -> usize {
        self.index as usize
    }
}

/// Reference to a belt endpoint buffer.
///
/// Either points to the connection buffer arrays or to a Storage (special case).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferRef {
    /// Buffer in the connection buffer arrays.
    Buffer(ConnectionBufferId),
    /// Storage acting directly as source/sink (no buffer).
    Storage(StorageId),
}

/// Unified connection buffer enum supporting all buffer semantics.
///
/// Three variants for different use cases:
/// - `Router`: Passthrough (single stack, no limit) - implements both BeltSink and BeltSource
/// - `Input`: Batching with item limit - BeltSink only
/// - `Output`: Batching with output stack size - BeltSource only
#[derive(Debug, Clone)]
pub enum ConnectionBuffer {
    /// Router buffer: single-stack passthrough, works as both sink and source.
    Router(RouterBuffer),
    /// Factory/station input: batching accumulator, BeltSink only.
    Input(BufferedInputConnection),
    /// Factory/station output: batching with output stack size, BeltSource only.
    Output(BufferedOutputConnection),
}

impl ConnectionBuffer {
    /// Creates a new router (passthrough) buffer.
    pub fn router() -> Self {
        Self::Router(RouterBuffer::new())
    }

    /// Creates a new input (batching sink) buffer.
    pub fn input(item_limit: u16, item_filter: Option<Vec<ItemType>>) -> Self {
        Self::Input(BufferedInputConnection::new(item_limit, item_filter))
    }

    /// Creates a new output (batching source) buffer.
    pub fn output(
        item_limit: u16,
        output_stack_size: u16,
        item_filter: Option<Vec<ItemType>>,
    ) -> Self {
        Self::Output(BufferedOutputConnection::new(
            item_limit,
            output_stack_size,
            item_filter,
        ))
    }

    /// Returns true if this buffer is empty.
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Router(b) => b.is_empty(),
            Self::Input(b) => b.is_empty(),
            Self::Output(b) => b.is_empty(),
        }
    }

    /// Returns the inner router buffer if this is the Router variant.
    pub fn as_router(&self) -> Option<&RouterBuffer> {
        match self {
            Self::Router(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner router buffer mutably if this is the Router variant.
    pub fn as_router_mut(&mut self) -> Option<&mut RouterBuffer> {
        match self {
            Self::Router(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner input connection if this is the Input variant.
    pub fn as_input(&self) -> Option<&BufferedInputConnection> {
        match self {
            Self::Input(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner input connection mutably if this is the Input variant.
    pub fn as_input_mut(&mut self) -> Option<&mut BufferedInputConnection> {
        match self {
            Self::Input(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output connection if this is the Output variant.
    pub fn as_output(&self) -> Option<&BufferedOutputConnection> {
        match self {
            Self::Output(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output connection mutably if this is the Output variant.
    pub fn as_output_mut(&mut self) -> Option<&mut BufferedOutputConnection> {
        match self {
            Self::Output(b) => Some(b),
            _ => None,
        }
    }
}

impl BeltSink for ConnectionBuffer {
    fn max_acceptable_stacks(&self, stack: &Stack) -> u32 {
        match self {
            Self::Router(b) => b.max_acceptable_stacks(stack),
            Self::Input(b) => b.max_acceptable_stacks(stack),
            Self::Output(_) => {
                // Output buffers should not be used as sinks in normal operation.
                // This can happen if edges are misconfigured.
                0
            }
        }
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        match self {
            Self::Router(b) => b.accept_stack(stack),
            Self::Input(b) => b.accept_stack(stack),
            Self::Output(_) => false,
        }
    }
}

impl BeltSource for ConnectionBuffer {
    fn has_items(&self) -> bool {
        match self {
            Self::Router(b) => b.has_items(),
            Self::Input(_) => {
                // Input buffers should not be used as sources in normal operation.
                false
            }
            Self::Output(b) => b.has_items(),
        }
    }

    fn pull_for_belt(&mut self, max_stacks: u32) -> Vec<Stack> {
        match self {
            Self::Router(b) => b.pull_for_belt(max_stacks),
            Self::Input(_) => Vec::new(),
            Self::Output(b) => b.pull_for_belt(max_stacks),
        }
    }
}

/// SoA storage for all connection buffers in a segment.
///
/// Provides O(1) buffer access by ID, enabling simplified endpoint resolution
/// and future parallel belt execution.
#[derive(Debug, Clone)]
pub struct ConnectionBufferArrays {
    /// The actual buffer storage.
    buffers: Vec<ConnectionBuffer>,
    /// Generation counter per slot for stale ID detection.
    generations: Vec<u32>,
    /// Bitmap tracking which slots are alive.
    is_alive: PackedBitmap,
    /// Free list for slot reuse.
    free_list: Vec<u32>,
}

impl Default for ConnectionBufferArrays {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectionBufferArrays {
    /// Creates an empty buffer arrays storage.
    pub fn new() -> Self {
        Self {
            buffers: Vec::new(),
            generations: Vec::new(),
            is_alive: PackedBitmap::new(0),
            free_list: Vec::new(),
        }
    }

    /// Creates buffer arrays with pre-allocated capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buffers: Vec::with_capacity(capacity),
            generations: Vec::with_capacity(capacity),
            is_alive: PackedBitmap::new(capacity),
            free_list: Vec::new(),
        }
    }

    /// Returns the number of live buffers.
    pub fn len(&self) -> usize {
        self.buffers.len() - self.free_list.len()
    }

    /// Returns true if there are no live buffers.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Allocates a new buffer and returns its ID.
    pub fn allocate(&mut self, buffer: ConnectionBuffer) -> ConnectionBufferId {
        if let Some(reuse_idx) = self.free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.buffers[idx] = buffer;
            self.is_alive.set(idx);
            ConnectionBufferId::new(reuse_idx, generation)
        } else {
            let idx = self.buffers.len();
            self.buffers.push(buffer);
            self.generations.push(0);
            // Resize bitmap to accommodate new index
            if idx >= self.is_alive.len() {
                self.is_alive.resize(idx + 1);
            }
            self.is_alive.set(idx);
            ConnectionBufferId::new(idx as u32, 0)
        }
    }

    /// Allocates a router (passthrough) buffer.
    pub fn allocate_router(&mut self) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::router())
    }

    /// Allocates an input (batching sink) buffer.
    pub fn allocate_input(
        &mut self,
        item_limit: u16,
        item_filter: Option<Vec<ItemType>>,
    ) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::input(item_limit, item_filter))
    }

    /// Allocates an output (batching source) buffer.
    pub fn allocate_output(
        &mut self,
        item_limit: u16,
        output_stack_size: u16,
        item_filter: Option<Vec<ItemType>>,
    ) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::output(
            item_limit,
            output_stack_size,
            item_filter,
        ))
    }

    /// Removes a buffer by ID. Returns true if it was removed.
    pub fn remove(&mut self, id: ConnectionBufferId) -> bool {
        let idx = id.idx();
        if idx >= self.buffers.len() {
            return false;
        }
        if !self.is_alive.get(idx) || self.generations[idx] != id.generation {
            return false;
        }

        self.is_alive.clear_bit(idx);
        self.free_list.push(id.index);
        true
    }

    /// Returns true if the buffer ID is valid and alive.
    pub fn is_valid(&self, id: ConnectionBufferId) -> bool {
        let idx = id.idx();
        idx < self.buffers.len() && self.is_alive.get(idx) && self.generations[idx] == id.generation
    }

    /// Gets an immutable reference to a buffer by ID.
    pub fn get(&self, id: ConnectionBufferId) -> Option<&ConnectionBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get(id.idx())
    }

    /// Gets a mutable reference to a buffer by ID.
    pub fn get_mut(&mut self, id: ConnectionBufferId) -> Option<&mut ConnectionBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get_mut(id.idx())
    }

    /// Gets a mutable reference to a buffer as a BeltSink.
    pub fn sink_mut(&mut self, id: ConnectionBufferId) -> Option<&mut dyn BeltSink> {
        self.get_mut(id).map(|b| b as &mut dyn BeltSink)
    }

    /// Gets a mutable reference to a buffer as a BeltSource.
    pub fn source_mut(&mut self, id: ConnectionBufferId) -> Option<&mut dyn BeltSource> {
        self.get_mut(id).map(|b| b as &mut dyn BeltSource)
    }

    /// Gets mutable references to two distinct buffers simultaneously.
    ///
    /// Returns (None, None) if the IDs are the same or either is invalid.
    /// This is safe because we verify the indices are distinct before borrowing.
    pub fn get_pair_mut(
        &mut self,
        id1: ConnectionBufferId,
        id2: ConnectionBufferId,
    ) -> (Option<&mut ConnectionBuffer>, Option<&mut ConnectionBuffer>) {
        // Same ID = can't borrow twice
        if id1.index == id2.index {
            return (None, None);
        }

        // Check validity using indices directly to avoid borrow issues
        let idx1 = id1.idx();
        let idx2 = id2.idx();

        let valid1 = idx1 < self.buffers.len()
            && self.is_alive.get(idx1)
            && self.generations[idx1] == id1.generation;
        let valid2 = idx2 < self.buffers.len()
            && self.is_alive.get(idx2)
            && self.generations[idx2] == id2.generation;

        if !valid1 || !valid2 {
            return (None, None);
        }

        // Both valid and distinct - use split_at_mut for safe simultaneous access
        if idx1 < idx2 {
            let (left, right) = self.buffers.split_at_mut(idx2);
            (Some(&mut left[idx1]), Some(&mut right[0]))
        } else {
            let (left, right) = self.buffers.split_at_mut(idx1);
            (Some(&mut right[0]), Some(&mut left[idx2]))
        }
    }

    /// Iterates over all live buffer IDs.
    pub fn iter_ids(&self) -> impl Iterator<Item = ConnectionBufferId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(|idx| ConnectionBufferId::new(idx as u32, self.generations[idx]))
    }

    /// Returns the total capacity (including dead slots).
    pub fn capacity(&self) -> usize {
        self.buffers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocate_and_access_buffers() {
        let mut buffers = ConnectionBufferArrays::new();

        let router_id = buffers.allocate_router();
        let input_id = buffers.allocate_input(10, None);
        let output_id = buffers.allocate_output(10, 5, None);

        assert_eq!(buffers.len(), 3);
        assert!(buffers.is_valid(router_id));
        assert!(buffers.is_valid(input_id));
        assert!(buffers.is_valid(output_id));

        // Check variants
        assert!(buffers.get(router_id).unwrap().as_router().is_some());
        assert!(buffers.get(input_id).unwrap().as_input().is_some());
        assert!(buffers.get(output_id).unwrap().as_output().is_some());
    }

    #[test]
    fn remove_and_reuse_slots() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_router();
        let id2 = buffers.allocate_router();
        assert_eq!(buffers.len(), 2);

        // Remove first
        assert!(buffers.remove(id1));
        assert_eq!(buffers.len(), 1);
        assert!(!buffers.is_valid(id1));
        assert!(buffers.is_valid(id2));

        // Allocate reuses slot
        let id3 = buffers.allocate_router();
        assert_eq!(buffers.len(), 2);
        assert_eq!(id3.index, id1.index);
        assert_ne!(id3.generation, id1.generation);

        // Old ID still invalid
        assert!(!buffers.is_valid(id1));
        assert!(buffers.is_valid(id3));
    }

    #[test]
    fn get_pair_mut_distinct_indices() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_router();
        let id2 = buffers.allocate_input(10, None);

        let (buf1, buf2) = buffers.get_pair_mut(id1, id2);
        assert!(buf1.is_some());
        assert!(buf2.is_some());
    }

    #[test]
    fn get_pair_mut_same_index_returns_none() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_router();

        let (buf1, buf2) = buffers.get_pair_mut(id1, id1);
        assert!(buf1.is_none());
        assert!(buf2.is_none());
    }

    #[test]
    fn belt_sink_source_dispatch() {
        let mut buffers = ConnectionBufferArrays::new();

        // Router works as both
        let router_id = buffers.allocate_router();
        {
            let router = buffers.get_mut(router_id).unwrap();
            let stack = Stack::new(1, 5);
            assert_eq!(router.max_acceptable_stacks(&stack), 1);
            assert!(router.accept_stack(&stack));
            assert!(router.has_items());
        }

        // Input works as sink only
        let input_id = buffers.allocate_input(10, None);
        {
            let input = buffers.get_mut(input_id).unwrap();
            let stack = Stack::new(1, 5);
            assert!(input.max_acceptable_stacks(&stack) > 0);
            assert!(input.accept_stack(&stack));
            // has_items returns false for Input (not a source)
            assert!(!input.has_items());
        }

        // Output works as source only
        let output_id = buffers.allocate_output(10, 5, None);
        {
            let output = buffers.get_mut(output_id).unwrap();
            let stack = Stack::new(1, 5);
            // max_acceptable_stacks returns 0 for Output (not a sink)
            assert_eq!(output.max_acceptable_stacks(&stack), 0);
        }
    }
}
