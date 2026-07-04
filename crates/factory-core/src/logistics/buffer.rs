//! Buffer types for belt endpoint connections.
//!
//! This module provides all buffer types used for connecting belts to factories,
//! routers, and other components:
//!
//! # Buffer Types
//!
//! - **StackBuffer**: Single-stack passthrough buffers for routers
//!   - `InputStackBuffer`: Receives from belts (implements `BeltSink`)
//!   - `OutputStackBuffer`: Provides to belts (implements `BeltSource`)
//!
//! - **ItemBuffer**: Batching accumulators for factories/slots
//!   - `InputItemBuffer`: Receives from belts, factories pull items (implements `BeltSink`)
//!   - `OutputItemBuffer`: Factories push items, provides to belts (implements `BeltSource`)
//!
//! # Storage
//!
//! - `ConnectionBuffer`: Enum wrapper unifying all buffer types for polymorphic access
//! - `ConnectionBufferArrays`: SoA storage with per-slot generation sidecar
//!   for wire-level ABA defense (consulted only at wire ingress)
//! - `ConnectionBufferId`: Narrow `u16` slot id (defined in `factory-types`)
//! - `BufferRef`: Reference enum pointing to buffer arrays or direct Storage

use crate::logistics::config::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
use crate::logistics::{MultiStack, Stack};
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use factory_types::{
    ConnectionBufferGeneration, ConnectionBufferId, ItemType, SlotLimitConfigId, StorageId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

// =============================================================================
// Buffer Filter
// =============================================================================

/// Filter controlling which item types a buffer accepts.
///
/// Under the typed-ports model, each factory buffer is typed to exactly one
/// item type (matching its recipe slot). Unused buffers reject everything.
///
/// 4 bytes (Copy) vs the old `Option<Vec<ItemType>>` (24+ bytes, heap-allocated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum BufferFilter {
    /// Accepts exactly one item type. Used for recipe-bound ports.
    Typed(ItemType),
    /// Rejects all items. Used for unused extra buffers.
    RejectAll,
}

// =============================================================================
// Buffer Slot Info
// =============================================================================

/// Per-buffer snapshot of a single connection buffer's state.
///
/// Describes the filter, current contents, and capacity of one input or output
/// item buffer. Stack buffers (used by routers) are not representable here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferSlotInfo {
    /// The filter applied to this buffer.
    pub filter: BufferFilter,
    /// The item type currently stored in this buffer, if any.
    pub current_item_type: Option<ItemType>,
    /// Number of items currently in this buffer.
    pub item_count: u16,
    /// Maximum number of items this buffer can hold.
    pub capacity: u16,
    /// The buffer's slot-limit config id. Resolves against
    /// `Universe::slot_limit_registry()` for per-item-type stack
    /// limits. Carried so render-overlay prediction (planned, see
    /// `docs/claude/overlay.md`) can compute
    /// `factory_buffer_push` overflow against the cached buffer
    /// state without locking the segment.
    pub slot_limit_config_id: SlotLimitConfigId,
}

// =============================================================================
// Traits
// =============================================================================

/// A sink that receives stacks from a belt (belt output endpoint).
///
/// Currently only implemented by `InputStackBuffer` (for router inputs).
/// For factory input buffers and storage, use
/// [`SinkEndpoint`](crate::logistics::belt_endpoints::SinkEndpoint) which handles
/// per-item-type limit resolution automatically.
pub trait BeltSink {
    /// Tries to accept a single stack into the sink.
    ///
    /// Returns the number of items that could **not** be accepted (leftover).
    /// - `0` means the entire stack was consumed.
    /// - `stack.item_count` means nothing was accepted (full, filtered, etc.).
    /// - A value in between means partial acceptance (e.g. storage merged some items
    ///   into existing slots but had no room for the remainder).
    fn try_accept_stack(&mut self, stack: &Stack) -> u16;
}

/// A source that provides stacks to a belt (belt input endpoint).
///
/// Implementors include `OutputStackBuffer`, `OutputItemBuffer`, and `Storage`.
/// This trait provides a unified interface for belt filling operations.
pub trait BeltSource {
    /// Returns `true` if there are items available to pull.
    fn has_items(&self) -> bool;

    /// Pulls up to `max_stacks` from the source for belt insertion.
    ///
    /// The `config` provides global stack size defaults (with per-item-type overrides).
    /// Implementations may use a local override instead of looking up the config.
    ///
    /// Returns multi-stacks suitable for appending to a belt. Each stack may have
    /// `multiplicity > 1` for efficient batch representation.
    fn pull_for_belt(&mut self, max_stacks: u32, config: &StackSizeConfig) -> Vec<MultiStack>;
}

// =============================================================================
// Stack Buffers (Single-stack passthrough for routers)
// =============================================================================

/// A single-stack input buffer for router connections.
///
/// Receives items from belts and holds them until the router transfers
/// them to output buffers. Stacks always have `multiplicity=1`.
///
/// Implements `BeltSink` only (receives from belts).
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct InputStackBuffer {
    stack: Option<Stack>,
}

impl InputStackBuffer {
    /// Creates a new empty input stack buffer.
    pub fn new() -> Self {
        Self { stack: None }
    }

    /// Returns true if the buffer is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.stack.is_none()
    }

    /// Returns true if the buffer has an item.
    #[inline]
    pub fn has_item(&self) -> bool {
        self.stack.is_some()
    }

    /// Peeks at the buffered stack without removing it.
    #[inline]
    pub fn peek(&self) -> Option<&Stack> {
        self.stack.as_ref()
    }

    /// Takes the buffered stack (removes and returns it).
    #[inline]
    pub fn take(&mut self) -> Option<Stack> {
        self.stack.take()
    }

    /// Puts a stack into the buffer.
    ///
    /// Returns `true` if the stack was accepted, `false` if the buffer was already full.
    pub fn put(&mut self, stack: Stack) -> bool {
        if self.stack.is_some() {
            return false;
        }
        self.stack = Some(stack);
        true
    }

    /// Returns the item type if the buffer has items.
    #[inline]
    pub fn item_type(&self) -> Option<ItemType> {
        self.stack.as_ref().map(|s| s.item_type)
    }

    /// Returns the item count in the buffer (0 or the stack's item_count).
    #[inline]
    pub fn item_count(&self) -> u16 {
        self.stack.as_ref().map(|s| s.item_count).unwrap_or(0)
    }
}

impl BeltSink for InputStackBuffer {
    fn try_accept_stack(&mut self, stack: &Stack) -> u16 {
        if self.put(*stack) {
            0
        } else {
            stack.item_count
        }
    }
}

/// A single-stack output buffer for router connections.
///
/// Holds items placed by the router until belts pull them.
/// Stacks always have `multiplicity=1`.
///
/// Implements `BeltSource` only (provides to belts).
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct OutputStackBuffer {
    stack: Option<Stack>,
}

impl OutputStackBuffer {
    /// Creates a new empty output stack buffer.
    pub fn new() -> Self {
        Self { stack: None }
    }

    /// Returns true if the buffer is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.stack.is_none()
    }

    /// Returns true if the buffer has an item.
    #[inline]
    pub fn has_item(&self) -> bool {
        self.stack.is_some()
    }

    /// Peeks at the buffered stack without removing it.
    #[inline]
    pub fn peek(&self) -> Option<&Stack> {
        self.stack.as_ref()
    }

    /// Takes the buffered stack (removes and returns it).
    #[inline]
    pub fn take(&mut self) -> Option<Stack> {
        self.stack.take()
    }

    /// Puts a stack into the buffer.
    ///
    /// Returns `true` if the stack was accepted, `false` if the buffer was already full.
    pub fn put(&mut self, stack: Stack) -> bool {
        if self.stack.is_some() {
            return false;
        }
        self.stack = Some(stack);
        true
    }

    /// Returns the item type if the buffer has items.
    #[inline]
    pub fn item_type(&self) -> Option<ItemType> {
        self.stack.as_ref().map(|s| s.item_type)
    }

    /// Returns the item count in the buffer (0 or the stack's item_count).
    #[inline]
    pub fn item_count(&self) -> u16 {
        self.stack.as_ref().map(|s| s.item_count).unwrap_or(0)
    }
}

impl BeltSource for OutputStackBuffer {
    fn has_items(&self) -> bool {
        self.has_item()
    }

    fn pull_for_belt(&mut self, max_stacks: u32, _config: &StackSizeConfig) -> Vec<MultiStack> {
        if max_stacks == 0 {
            return Vec::new();
        }
        self.take().into_iter().map(|s| s.into()).collect()
    }
}

// =============================================================================
// Item Buffers (Batching accumulators for factories/slots)
// =============================================================================

/// Shared state for item buffers.
/// Both input and output buffers use the same buffering logic.
///
/// Limits are resolved on demand from the caller-supplied `&SlotLimitConfig`
/// at every hot-path call — never cached. This means a `SlotLimitConfig`
/// mutation via the registry is observed by every buffer instantly, with no
/// per-buffer refresh step. The `slot_limit_config_id` is retained so
/// endpoint resolution (see `make_sink_endpoint`) can hand the right
/// `&SlotLimitConfig` reference to the buffer's hot path.
///
/// This type is `pub` because `InputItemBuffer` and `OutputItemBuffer` implement
/// `Deref<Target = ItemBufferState>`, but all fields and methods are crate-private.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ItemBufferState {
    pub(crate) slot_limit_config_id: SlotLimitConfigId,
    pub(crate) filter: BufferFilter,
    pub(crate) buffer: Option<Stack>,
}

impl ItemBufferState {
    pub(crate) fn new(config_id: SlotLimitConfigId, filter: BufferFilter) -> Self {
        Self {
            slot_limit_config_id: config_id,
            filter,
            buffer: None,
        }
    }

    /// Resolves the slot limit for the buffer's current contents/filter.
    #[inline]
    fn limit_for(&self, config: &SlotLimitConfig) -> u16 {
        if let Some(stack) = &self.buffer {
            config.get(stack.item_type)
        } else {
            match self.filter {
                BufferFilter::Typed(t) => config.get(t),
                BufferFilter::RejectAll => 0,
            }
        }
    }

    pub(crate) fn filter(&self) -> BufferFilter {
        self.filter
    }

    pub(crate) fn buffered_item_count(&self) -> u16 {
        self.buffer
            .as_ref()
            .map(|stack| stack.item_count)
            .unwrap_or(0)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buffer.is_none()
    }

    pub(crate) fn current_item_type(&self) -> Option<ItemType> {
        self.buffer.as_ref().map(|stack| stack.item_type)
    }

    pub(crate) fn can_accept_multistack(
        &self,
        stack: &MultiStack,
        config: &SlotLimitConfig,
    ) -> bool {
        match self.filter {
            BufferFilter::RejectAll => return false,
            BufferFilter::Typed(t) if t != stack.item_type => return false,
            _ => {}
        }

        let stack_items = stack.item_count as u32 * stack.multiplicity as u32;
        if stack_items == 0 {
            return true;
        }

        let limit = config.get(stack.item_type) as u32;
        match &self.buffer {
            None => stack_items <= limit,
            Some(existing) => {
                if existing.item_type != stack.item_type {
                    return false;
                }

                let total = existing.item_count as u32 + stack_items;
                total <= limit
            }
        }
    }

    pub(crate) fn accept_multistack(
        &mut self,
        stack: &MultiStack,
        config: &SlotLimitConfig,
    ) -> bool {
        if !self.can_accept_multistack(stack, config) {
            return false;
        }

        let total_items = stack.item_count as u32 * stack.multiplicity as u32;
        match self.buffer.as_mut() {
            Some(existing) => {
                existing.item_count += total_items as u16;
            }
            None => {
                self.buffer = Some(Stack {
                    item_type: stack.item_type,
                    item_count: total_items as u16,
                });
            }
        }

        true
    }

    pub(crate) fn try_accept_stack(&mut self, stack: &Stack, config: &SlotLimitConfig) -> u16 {
        match self.filter {
            BufferFilter::RejectAll => return stack.item_count,
            BufferFilter::Typed(t) if t != stack.item_type => return stack.item_count,
            _ => {}
        }

        let limit = config.get(stack.item_type);
        match self.buffer.as_mut() {
            Some(existing) => {
                if existing.item_type != stack.item_type {
                    return stack.item_count;
                }
                let total = existing.item_count as u32 + stack.item_count as u32;
                if total > limit as u32 {
                    return stack.item_count;
                }
                existing.item_count = total as u16;
                0
            }
            None => {
                if stack.item_count > limit {
                    return stack.item_count;
                }
                self.buffer = Some(*stack);
                0
            }
        }
    }

    pub(crate) fn inc_item_count(
        &mut self,
        item_type: ItemType,
        item_count: u16,
        config: &SlotLimitConfig,
    ) -> u16 {
        match self.filter {
            BufferFilter::RejectAll => return item_count,
            BufferFilter::Typed(t) if t != item_type => return item_count,
            _ => {}
        }

        let limit = config.get(item_type);
        match self.buffer.as_mut() {
            Some(buffer) => {
                if buffer.item_type != item_type {
                    return item_count;
                }
                let allowed = limit - buffer.item_count;
                let amount_to_add = item_count.min(allowed);
                buffer.item_count += amount_to_add;
                item_count - amount_to_add
            }
            None => {
                let amount_to_add = item_count.min(limit);
                if amount_to_add > 0 {
                    self.buffer = Some(Stack {
                        item_type,
                        item_count: amount_to_add,
                    });
                }
                item_count - amount_to_add
            }
        }
    }

    pub(crate) fn dec_item_count(&mut self, item_count: u16) -> u16 {
        let buffer = if let Some(buffer) = self.buffer.as_mut() {
            buffer
        } else {
            return item_count;
        };

        let current = buffer.item_count;
        let amount_to_remove = item_count.min(current);
        buffer.item_count -= amount_to_remove;

        if buffer.item_count == 0 {
            self.buffer = None;
        }

        item_count - amount_to_remove
    }

    pub(crate) fn max_acceptable_item_count(&self, config: &SlotLimitConfig) -> u16 {
        let limit = self.limit_for(config);
        if let Some(buffer) = &self.buffer {
            limit - buffer.item_count
        } else {
            limit
        }
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self, config: &SlotLimitConfig) {
        // 1. Capacity invariant
        let limit = self.limit_for(config);
        debug_assert!(
            self.buffered_item_count() <= limit,
            "buffered_item_count()={} exceeds item_limit={}",
            self.buffered_item_count(),
            limit
        );

        // 2. Empty consistency
        if self.buffer.is_none() {
            debug_assert_eq!(
                self.buffered_item_count(),
                0,
                "buffer is None but buffered_item_count()={}",
                self.buffered_item_count()
            );
        }

        // 3. Non-empty buffer has positive item_count
        if let Some(buffer) = &self.buffer {
            debug_assert!(
                buffer.item_count > 0,
                "buffer has item_type={} but item_count=0",
                buffer.item_type
            );
        }

        // 4. Filter enforcement: buffer item type must match typed filter
        if let Some(buffer) = &self.buffer
            && let BufferFilter::Typed(t) = self.filter
        {
            debug_assert_eq!(
                buffer.item_type, t,
                "buffer item_type={} doesn't match filter type {}",
                buffer.item_type, t
            );
        }

        // 5. RejectAll buffers must be empty
        if matches!(self.filter, BufferFilter::RejectAll) {
            debug_assert!(
                self.buffer.is_none(),
                "RejectAll buffer contains items: {:?}",
                self.buffer
            );
        }
    }
}

/// A batching input buffer for factory/slot inputs.
///
/// Receives items from belts and accumulates them until factories
/// pull them for production. Implements `BeltSink` only.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct InputItemBuffer {
    state: ItemBufferState,
    /// When `Some(n)`, the owning factory should be woken when buffered item count
    /// reaches or exceeds `n`. One-shot: cleared when the threshold fires.
    /// Set by factory idle logic when input-starved; checked after belt pushes items.
    wake_threshold: Option<u16>,
}

impl InputItemBuffer {
    pub fn new(config_id: SlotLimitConfigId, filter: BufferFilter) -> Self {
        Self {
            state: ItemBufferState::new(config_id, filter),
            wake_threshold: None,
        }
    }

    /// Returns the buffered stack if any. Used for serialization.
    pub fn buffer(&self) -> Option<&Stack> {
        self.state.buffer.as_ref()
    }

    /// Creates a buffer with a pre-populated buffer. Used for deserialization.
    pub fn with_buffer(
        config_id: SlotLimitConfigId,
        filter: BufferFilter,
        buffer: Option<Stack>,
    ) -> Self {
        let mut conn = Self::new(config_id, filter);
        conn.state.buffer = buffer;
        conn
    }

    /// Returns the wake threshold, if set.
    pub(crate) fn wake_threshold(&self) -> Option<u16> {
        self.wake_threshold
    }

    /// Sets the wake threshold.
    ///
    /// When `Some(n)`, belt wake processing should wake the owning factory when
    /// this buffer's item count reaches or exceeds `n`.
    pub(crate) fn set_wake_threshold(&mut self, threshold: Option<u16>) {
        self.wake_threshold = threshold;
    }

    /// Clears the wake threshold (sets to `None`).
    pub(crate) fn clear_wake_threshold(&mut self) {
        self.wake_threshold = None;
    }

    /// Returns the slot limit config ID this buffer was allocated against.
    pub fn slot_limit_config_id(&self) -> SlotLimitConfigId {
        self.state.slot_limit_config_id
    }

    /// Replaces the buffer's stored `SlotLimitConfigId`. Buffer contents are
    /// preserved: limits are resolved from the registry at every hot-path
    /// call, so a wider config is observed automatically and a narrower one
    /// only constrains future pushes (existing items drain naturally rather
    /// than being silently displaced on swap).
    pub fn set_slot_limit_config_id(&mut self, config_id: SlotLimitConfigId) {
        self.state.slot_limit_config_id = config_id;
    }

    /// Returns the maximum number of items this buffer can hold for its
    /// current contents/filter, resolved from the supplied config.
    pub fn item_limit(&self, config: &SlotLimitConfig) -> u16 {
        self.state.limit_for(config)
    }

    /// Sets the buffer filter, displacing any incompatible buffered items.
    ///
    /// Returns the displaced stack if the buffer contained items incompatible
    /// with the new filter (wrong type for `Typed`, or any items for `RejectAll`).
    pub fn set_filter(&mut self, filter: BufferFilter) -> Option<Stack> {
        let displaced = match (&self.state.buffer, filter) {
            (Some(stack), BufferFilter::Typed(t)) if stack.item_type != t => {
                self.state.buffer.take()
            }
            (Some(_), BufferFilter::RejectAll) => self.state.buffer.take(),
            _ => None,
        };
        self.state.filter = filter;
        self.wake_threshold = None; // Stale after filter change
        displaced
    }

    /// Sets the filter to `RejectAll`, displacing any buffered items.
    pub fn set_reject_all(&mut self) -> Option<Stack> {
        let displaced = self.state.buffer.take();
        self.state.filter = BufferFilter::RejectAll;
        self.wake_threshold = None; // Stale after filter change
        displaced
    }

    // --- Pub wrappers for methods on ItemBufferState needed by external crates ---

    /// Returns the buffer filter.
    pub fn filter(&self) -> BufferFilter {
        self.state.filter()
    }

    /// Returns the number of items currently buffered.
    pub fn buffered_item_count(&self) -> u16 {
        self.state.buffered_item_count()
    }

    /// Returns true if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Returns the item type currently in the buffer, if any.
    pub fn current_item_type(&self) -> Option<ItemType> {
        self.state.current_item_type()
    }

    /// Adds items to the buffer. Returns the number of items that couldn't fit.
    pub fn inc_item_count(
        &mut self,
        item_type: ItemType,
        item_count: u16,
        config: &SlotLimitConfig,
    ) -> u16 {
        self.state.inc_item_count(item_type, item_count, config)
    }

    /// Removes up to `item_count` items from the buffer. Returns the
    /// number of items that could not be removed (because the buffer
    /// was empty or held fewer items).
    ///
    /// Mirrors the `pub(crate) fn dec_item_count` on `ItemBufferState`
    /// (shared between input and output buffers); exposed as a public
    /// method here so render-overlay prediction in `factory-client` can
    /// compute `factory_buffer_pull` results against a temp
    /// [`InputItemBuffer`] built from cached [`BufferSlotInfo`].
    pub fn dec_item_count(&mut self, item_count: u16) -> u16 {
        self.state.dec_item_count(item_count)
    }

    /// Reconstructs a temp [`InputItemBuffer`] from a cached
    /// [`BufferSlotInfo`] snapshot. Used by render-overlay prediction
    /// in `factory-client` so the same `inc_item_count` / `dec_item_count`
    /// arithmetic that the sim apply path runs against can be replayed
    /// against an off-segment temp without locking the segment.
    ///
    /// Both `InputItem` and `OutputItem` connection buffers share
    /// [`ItemBufferState`] semantics for `inc_item_count` and
    /// `dec_item_count`, so the overlay layer doesn't need to
    /// distinguish — it always builds the temp as an
    /// `InputItemBuffer` regardless of the cached buffer's actual
    /// direction. The wake-threshold field is irrelevant for
    /// prediction (overlay never affects wake state), so it's left
    /// at the default `None`.
    pub fn from_observed_buffer_state(info: &BufferSlotInfo) -> Self {
        let buffer = match info.current_item_type {
            Some(item_type) if info.item_count > 0 => Some(Stack {
                item_type,
                item_count: info.item_count,
            }),
            _ => None,
        };
        InputItemBuffer::with_buffer(info.slot_limit_config_id, info.filter, buffer)
    }
}

impl std::ops::Deref for InputItemBuffer {
    type Target = ItemBufferState;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl std::ops::DerefMut for InputItemBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

impl InputItemBuffer {
    /// Accepts a stack into this buffer, resolving the per-item-type limit
    /// from the caller-supplied config at call time. Returns leftover items.
    pub fn try_accept_stack(&mut self, stack: &Stack, config: &SlotLimitConfig) -> u16 {
        self.state.try_accept_stack(stack, config)
    }

    /// Pulls items from this buffer as stacks. Mirrors `Buffer::buffer_pull`
    /// but is exposed inherently because the `Buffer` trait was removed —
    /// no production code uses these as trait objects.
    pub fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<MultiStack> {
        if max_stacks == 0 || stack_size == 0 {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        while stacks_remaining > 0 {
            let available = self.buffered_item_count();
            if available == 0 {
                break;
            }

            let item_type = match self.current_item_type() {
                Some(t) => t,
                None => break,
            };

            let to_take = available.min(stack_size);
            let leftover = self.dec_item_count(to_take);
            let taken = to_take - leftover;

            if taken > 0 {
                result.push(MultiStack {
                    item_type,
                    item_count: taken,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
            } else {
                break;
            }
        }

        result
    }
}

/// A batching output buffer for factory/slot outputs.
///
/// Factories push items here, and belts pull them for transport.
/// Implements `BeltSource` only.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct OutputItemBuffer {
    state: ItemBufferState,
    /// Local override for output stack size.
    /// `Some(n)` = use this fixed value; `None` = use global `StackSizeConfig`.
    output_stack_size_override: Option<u16>,
    /// When `Some(n)`, the owning factory should be woken when buffered item count
    /// drops to or below `n`. One-shot: cleared when the threshold fires.
    /// Set by factory idle logic when output-blocked; checked after belt pulls items.
    wake_threshold: Option<u16>,
}

impl OutputItemBuffer {
    /// Creates a buffer with an explicit (local override) output stack size.
    pub fn new(config_id: SlotLimitConfigId, output_stack_size: u16, filter: BufferFilter) -> Self {
        debug_assert!(output_stack_size > 0, "output stack size must be non-zero");

        Self {
            state: ItemBufferState::new(config_id, filter),
            output_stack_size_override: Some(output_stack_size),
            wake_threshold: None,
        }
    }

    /// Creates a buffer that uses the global `StackSizeConfig` (no local override).
    pub fn new_with_global(config_id: SlotLimitConfigId, filter: BufferFilter) -> Self {
        Self {
            state: ItemBufferState::new(config_id, filter),
            output_stack_size_override: None,
            wake_threshold: None,
        }
    }

    /// Returns the local output stack size override, if any.
    pub fn output_stack_size_override(&self) -> Option<u16> {
        self.output_stack_size_override
    }

    /// Sets the local output stack size override.
    /// `None` = use global config; `Some(n)` = use this fixed value.
    pub fn set_output_stack_size_override(&mut self, size: Option<u16>) {
        if let Some(s) = size {
            debug_assert!(s > 0, "output stack size must be non-zero");
        }
        self.output_stack_size_override = size;
    }

    /// Returns the wake threshold, if set.
    pub(crate) fn wake_threshold(&self) -> Option<u16> {
        self.wake_threshold
    }

    /// Sets the wake threshold.
    ///
    /// When `Some(n)`, belt wake processing should wake the owning factory when
    /// this buffer's item count drops to or below `n`.
    pub(crate) fn set_wake_threshold(&mut self, threshold: Option<u16>) {
        self.wake_threshold = threshold;
    }

    /// Clears the wake threshold (sets to `None`).
    pub(crate) fn clear_wake_threshold(&mut self) {
        self.wake_threshold = None;
    }

    /// Resolves the output stack size: local override, or per-item from config.
    pub fn resolve_stack_size(&self, config: &StackSizeConfig) -> u16 {
        match self.output_stack_size_override {
            Some(size) => size,
            None => {
                // Look up per-item or default from config.
                // Use the buffer's current item type if available, otherwise default.
                match self.state.buffer.as_ref() {
                    Some(stack) => config.get(stack.item_type),
                    None => config.default_size(),
                }
            }
        }
    }

    /// Returns the buffered stack if any. Used for serialization.
    pub fn buffer(&self) -> Option<&Stack> {
        self.state.buffer.as_ref()
    }

    /// Creates a buffer with a pre-populated buffer. Used for deserialization.
    pub fn with_buffer(
        config_id: SlotLimitConfigId,
        output_stack_size: u16,
        filter: BufferFilter,
        buffer: Option<Stack>,
    ) -> Self {
        let mut conn = Self::new(config_id, output_stack_size, filter);
        conn.state.buffer = buffer;
        conn
    }

    /// Takes a single output stack from the buffer.
    ///
    /// `stack_size` determines the maximum items per stack.
    pub fn take_output_stack(&mut self, stack_size: u16) -> Option<MultiStack> {
        self.take_output_batch(1, stack_size)
            .and_then(|b| b.full_stack.or(b.partial_stack))
    }

    /// Takes up to `max_stacks` output stacks, each of up to `stack_size` items.
    pub fn take_output_batch(&mut self, max_stacks: u32, stack_size: u16) -> Option<OutputBatch> {
        if max_stacks == 0 {
            return None;
        }

        let buffer = self.state.buffer.as_ref()?;
        if buffer.item_count == 0 {
            return None;
        }

        let output_size = stack_size as u32;
        let mut items_available = buffer.item_count as u32;
        let mut slots_remaining = max_stacks;

        let mut full_stack_count = 0u32;
        if let Some(possible_full) = items_available.checked_div(output_size) {
            full_stack_count = possible_full.min(slots_remaining);
            items_available -= full_stack_count * output_size;
            slots_remaining -= full_stack_count;
        }

        let mut partial_stack_items = 0u16;
        if slots_remaining > 0 && items_available > 0 {
            partial_stack_items = items_available as u16;
        }

        if full_stack_count == 0 && partial_stack_items == 0 {
            return None;
        }

        let consumed_items = (full_stack_count * output_size) + partial_stack_items as u32;

        let full_stack = if full_stack_count > 0 {
            Some(MultiStack {
                item_type: buffer.item_type,
                item_count: stack_size,
                multiplicity: full_stack_count as u16,
            })
        } else {
            None
        };

        let partial_stack = if partial_stack_items > 0 {
            Some(MultiStack {
                item_type: buffer.item_type,
                item_count: partial_stack_items,
                multiplicity: 1,
            })
        } else {
            None
        };

        let remaining = buffer.item_count as u32 - consumed_items;
        if remaining == 0 {
            self.state.buffer = None;
        } else if let Some(existing) = self.state.buffer.as_mut() {
            existing.item_count = remaining as u16;
        }

        Some(OutputBatch {
            full_stack,
            partial_stack,
        })
    }

    #[cfg(test)]
    pub fn peek_next_output(&self, stack_size: u16) -> Option<MultiStack> {
        let buffer = self.state.buffer.as_ref()?;
        let count = buffer.item_count.min(stack_size);

        if count == 0 {
            return None;
        }

        Some(MultiStack {
            item_type: buffer.item_type,
            item_count: count,
            multiplicity: 1,
        })
    }

    #[cfg(test)]
    pub fn take_next_output(&mut self, stack_size: u16) -> Option<MultiStack> {
        let count;
        {
            let buffer = self.state.buffer.as_ref()?;
            if buffer.item_count == 0 {
                return None;
            }
            count = buffer.item_count.min(stack_size);
        }

        let buffer = self.state.buffer.take().expect("buffer existed");
        let emitted = MultiStack {
            item_type: buffer.item_type,
            item_count: count,
            multiplicity: 1,
        };

        if buffer.item_count > count {
            self.state.buffer = Some(Stack {
                item_type: buffer.item_type,
                item_count: buffer.item_count - count,
            });
        }

        Some(emitted)
    }

    /// Returns the slot limit config ID this buffer was allocated against.
    pub fn slot_limit_config_id(&self) -> SlotLimitConfigId {
        self.state.slot_limit_config_id
    }

    /// Replaces the buffer's stored `SlotLimitConfigId`. Buffer contents are
    /// preserved; see [`InputItemBuffer::set_slot_limit_config_id`] for the
    /// rationale.
    pub fn set_slot_limit_config_id(&mut self, config_id: SlotLimitConfigId) {
        self.state.slot_limit_config_id = config_id;
    }

    /// Returns the maximum number of items this buffer can hold for its
    /// current contents/filter, resolved from the supplied config.
    pub fn item_limit(&self, config: &SlotLimitConfig) -> u16 {
        self.state.limit_for(config)
    }

    /// Sets the buffer filter, displacing any incompatible buffered items.
    ///
    /// Returns the displaced stack if the buffer contained items incompatible
    /// with the new filter (wrong type for `Typed`, or any items for `RejectAll`).
    pub fn set_filter(&mut self, filter: BufferFilter) -> Option<Stack> {
        let displaced = match (&self.state.buffer, filter) {
            (Some(stack), BufferFilter::Typed(t)) if stack.item_type != t => {
                self.state.buffer.take()
            }
            (Some(_), BufferFilter::RejectAll) => self.state.buffer.take(),
            _ => None,
        };
        self.state.filter = filter;
        displaced
    }

    /// Sets the filter to `RejectAll`, displacing any buffered items.
    pub fn set_reject_all(&mut self) -> Option<Stack> {
        let displaced = self.state.buffer.take();
        self.state.filter = BufferFilter::RejectAll;
        displaced
    }

    /// Accepts a multi-stack into the buffer. Returns true if successful.
    pub fn accept_multistack(&mut self, stack: &MultiStack, config: &SlotLimitConfig) -> bool {
        self.state.accept_multistack(stack, config)
    }

    /// Adds items to the buffer. Returns the number of items that couldn't fit.
    pub fn inc_item_count(
        &mut self,
        item_type: ItemType,
        item_count: u16,
        config: &SlotLimitConfig,
    ) -> u16 {
        self.state.inc_item_count(item_type, item_count, config)
    }

    /// Returns the buffer filter.
    pub fn filter(&self) -> BufferFilter {
        self.state.filter()
    }

    /// Returns the number of items currently buffered.
    pub fn buffered_item_count(&self) -> u16 {
        self.state.buffered_item_count()
    }

    /// Returns true if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Returns the item type currently in the buffer, if any.
    pub fn current_item_type(&self) -> Option<ItemType> {
        self.state.current_item_type()
    }

    /// Resizes the output stack size override. Buffer must be empty.
    ///
    /// # Panics
    /// Debug-asserts if the buffer contains items.
    pub fn resize(&mut self, new_stack_size: Option<u16>) {
        debug_assert!(self.buffer.is_none(), "Cannot resize non-empty buffer");
        self.output_stack_size_override = new_stack_size;
    }

    /// Verifies the internal invariants of this buffer, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self, config: &SlotLimitConfig) {
        self.state.sanity_check(config);
        if let Some(size) = self.output_stack_size_override {
            debug_assert!(size > 0, "output_stack_size_override must be positive");
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _config: &SlotLimitConfig) {}
}

impl std::ops::Deref for OutputItemBuffer {
    type Target = ItemBufferState;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl std::ops::DerefMut for OutputItemBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

impl OutputItemBuffer {
    /// Pulls items from this buffer as stacks, capped at `stack_size` items
    /// each. Used by tests that exercise drain-and-emit behavior.
    pub fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<MultiStack> {
        if max_stacks == 0 || stack_size == 0 {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        // Use the local override if set, but cap at requested stack_size
        let base = self.output_stack_size_override.unwrap_or(stack_size);
        let effective_stack_size = base.min(stack_size);

        while stacks_remaining > 0 {
            let available = self.buffered_item_count();
            if available == 0 {
                break;
            }

            let item_type = match self.current_item_type() {
                Some(t) => t,
                None => break,
            };

            let to_take = available.min(effective_stack_size);
            let leftover = self.dec_item_count(to_take);
            let taken = to_take - leftover;

            if taken > 0 {
                result.push(MultiStack {
                    item_type,
                    item_count: taken,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
            } else {
                break;
            }
        }

        result
    }
}

impl BeltSource for OutputItemBuffer {
    fn has_items(&self) -> bool {
        !self.is_empty()
    }

    fn pull_for_belt(&mut self, max_stacks: u32, config: &StackSizeConfig) -> Vec<MultiStack> {
        let stack_size = self.resolve_stack_size(config);
        match self.take_output_batch(max_stacks, stack_size) {
            None => Vec::new(),
            Some(batch) => {
                let mut result = Vec::with_capacity(2);
                if let Some(full) = batch.full_stack {
                    result.push(full);
                }
                if let Some(partial) = batch.partial_stack {
                    result.push(partial);
                }
                result
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct OutputBatch {
    pub full_stack: Option<MultiStack>,
    pub partial_stack: Option<MultiStack>,
}

impl OutputBatch {
    pub fn num_stacks(&self) -> u32 {
        let mut used = 0;
        if let Some(full) = &self.full_stack {
            used += full.multiplicity as u32;
        }
        if self.partial_stack.is_some() {
            used += 1;
        }
        used
    }
}

// =============================================================================
// Connection Buffer Storage
// =============================================================================

/// Reference to a belt endpoint buffer.
///
/// Either points to the connection buffer arrays or to a Storage (special case).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum BufferRef {
    /// Buffer in the connection buffer arrays.
    Buffer(ConnectionBufferId),
    /// Storage acting directly as source/sink (no buffer).
    Storage(StorageId),
}

/// Unified connection buffer enum supporting all buffer semantics.
///
/// Four variants for different use cases with compile-time direction enforcement:
/// - `InputStack`: Single-stack passthrough input (BeltSink only)
/// - `OutputStack`: Single-stack passthrough output (BeltSource only)
/// - `InputItem`: Batching input with item limit (BeltSink only)
/// - `OutputItem`: Batching output with output stack size (BeltSource only)
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) enum ConnectionBuffer {
    /// Router input buffer: single-stack passthrough, BeltSink only.
    InputStack(InputStackBuffer),
    /// Router output buffer: single-stack passthrough, BeltSource only.
    OutputStack(OutputStackBuffer),
    /// Factory/slot input: batching accumulator, BeltSink only.
    InputItem(InputItemBuffer),
    /// Factory/slot output: batching with output stack size, BeltSource only.
    OutputItem(OutputItemBuffer),
}

impl ConnectionBuffer {
    /// Returns a small placeholder buffer for tombstoned slots.
    ///
    /// Used by `ConnectionBufferArrays::remove` to drop any heap the
    /// outgoing variant held (output stacks, input accumulators) so dead
    /// slots don't retain payloads or bloat `UniverseSnapshot`. Reuse via
    /// `allocate()` overwrites the slot entirely, so the placeholder is
    /// never observed as a live buffer.
    pub(crate) fn empty_tombstone() -> Self {
        Self::InputStack(InputStackBuffer::new())
    }

    /// Creates a new router input (passthrough) buffer.
    pub fn input_stack() -> Self {
        Self::InputStack(InputStackBuffer::new())
    }

    /// Creates a new router output (passthrough) buffer.
    pub fn output_stack() -> Self {
        Self::OutputStack(OutputStackBuffer::new())
    }

    /// Creates a new input (batching sink) buffer.
    pub fn input_item(config_id: SlotLimitConfigId, filter: BufferFilter) -> Self {
        Self::InputItem(InputItemBuffer::new(config_id, filter))
    }

    /// Creates a new output (batching source) buffer.
    ///
    /// `output_stack_size`: `Some(n)` = local override; `None` = use global `StackSizeConfig`.
    pub fn output_item(
        config_id: SlotLimitConfigId,
        output_stack_size: Option<u16>,
        filter: BufferFilter,
    ) -> Self {
        match output_stack_size {
            Some(size) => Self::OutputItem(OutputItemBuffer::new(config_id, size, filter)),
            None => Self::OutputItem(OutputItemBuffer::new_with_global(config_id, filter)),
        }
    }

    /// Returns true if this buffer is empty.
    pub fn is_empty(&self) -> bool {
        match self {
            Self::InputStack(b) => b.is_empty(),
            Self::OutputStack(b) => b.is_empty(),
            Self::InputItem(b) => b.is_empty(),
            Self::OutputItem(b) => b.is_empty(),
        }
    }

    /// Returns [`BufferSlotInfo`] for item buffers (InputItem / OutputItem),
    /// resolving capacity from the supplied slot limit config.
    ///
    /// Returns `None` for stack buffers (InputStack / OutputStack), which
    /// belong to routers and don't have the same filter/capacity semantics.
    pub fn item_slot_info(&self, config: &SlotLimitConfig) -> Option<BufferSlotInfo> {
        match self {
            Self::InputItem(b) => Some(BufferSlotInfo {
                filter: b.filter(),
                current_item_type: b.current_item_type(),
                item_count: b.buffered_item_count(),
                capacity: b.item_limit(config),
                slot_limit_config_id: b.slot_limit_config_id(),
            }),
            Self::OutputItem(b) => Some(BufferSlotInfo {
                filter: b.filter(),
                current_item_type: b.current_item_type(),
                item_count: b.buffered_item_count(),
                capacity: b.item_limit(config),
                slot_limit_config_id: b.slot_limit_config_id(),
            }),
            Self::InputStack(_) | Self::OutputStack(_) => None,
        }
    }

    /// Takes the stack from a stack buffer (InputStack or OutputStack).
    ///
    /// Returns `None` if the buffer is empty or is not a stack buffer variant.
    pub fn take_stack(&mut self) -> Option<Stack> {
        match self {
            Self::InputStack(b) => b.take(),
            Self::OutputStack(b) => b.take(),
            _ => None,
        }
    }

    /// Drains all items from this buffer, returning them as a Stack.
    ///
    /// Works for all buffer variants:
    /// - Stack buffers (InputStack/OutputStack): takes the single stack
    /// - Item buffers (InputItem/OutputItem): constructs a Stack from buffered count + type
    ///
    /// Returns `None` if the buffer is empty.
    pub fn drain_items(&mut self) -> Option<Stack> {
        match self {
            Self::InputStack(b) => b.take(),
            Self::OutputStack(b) => b.take(),
            Self::InputItem(b) => {
                let count = b.buffered_item_count();
                let item_type = b.current_item_type()?;
                if count == 0 {
                    return None;
                }
                b.dec_item_count(count);
                Some(Stack::new(item_type, count))
            }
            Self::OutputItem(b) => {
                let count = b.buffered_item_count();
                let item_type = b.current_item_type()?;
                if count == 0 {
                    return None;
                }
                b.dec_item_count(count);
                Some(Stack::new(item_type, count))
            }
        }
    }

    /// Returns the inner input stack buffer if this is the InputStack variant.
    #[cfg(test)]
    pub fn as_input_stack(&self) -> Option<&InputStackBuffer> {
        match self {
            Self::InputStack(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner input stack buffer mutably if this is the InputStack variant.
    #[cfg(test)]
    pub fn as_input_stack_mut(&mut self) -> Option<&mut InputStackBuffer> {
        match self {
            Self::InputStack(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output stack buffer if this is the OutputStack variant.
    #[cfg(test)]
    pub fn as_output_stack(&self) -> Option<&OutputStackBuffer> {
        match self {
            Self::OutputStack(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output stack buffer mutably if this is the OutputStack variant.
    #[cfg(test)]
    pub fn as_output_stack_mut(&mut self) -> Option<&mut OutputStackBuffer> {
        match self {
            Self::OutputStack(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner input item buffer if this is the InputItem variant.
    pub fn as_input_item(&self) -> Option<&InputItemBuffer> {
        match self {
            Self::InputItem(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner input item buffer mutably if this is the InputItem variant.
    pub fn as_input_item_mut(&mut self) -> Option<&mut InputItemBuffer> {
        match self {
            Self::InputItem(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output item buffer if this is the OutputItem variant.
    pub fn as_output_item(&self) -> Option<&OutputItemBuffer> {
        match self {
            Self::OutputItem(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner output item buffer mutably if this is the OutputItem variant.
    pub fn as_output_item_mut(&mut self) -> Option<&mut OutputItemBuffer> {
        match self {
            Self::OutputItem(b) => Some(b),
            _ => None,
        }
    }

    /// Sets the filter to `RejectAll`, displacing any buffered items.
    pub fn set_reject_all(&mut self) -> Option<Stack> {
        match self {
            Self::InputItem(b) => b.set_reject_all(),
            Self::OutputItem(b) => b.set_reject_all(),
            Self::InputStack(_) | Self::OutputStack(_) => None,
        }
    }

    /// Returns the `SlotLimitConfigId` for item buffers, or `None` for stack buffers.
    pub fn slot_limit_config_id(&self) -> Option<SlotLimitConfigId> {
        match self {
            Self::InputItem(b) => Some(b.slot_limit_config_id()),
            Self::OutputItem(b) => Some(b.slot_limit_config_id()),
            Self::InputStack(_) | Self::OutputStack(_) => None,
        }
    }

    /// Updates the stored `SlotLimitConfigId` on item buffers; no-op for
    /// stack buffers (which have no slot-limit concept). Buffer contents
    /// are preserved.
    pub fn set_slot_limit_config_id(&mut self, config_id: SlotLimitConfigId) {
        match self {
            Self::InputItem(b) => b.set_slot_limit_config_id(config_id),
            Self::OutputItem(b) => b.set_slot_limit_config_id(config_id),
            Self::InputStack(_) | Self::OutputStack(_) => {}
        }
    }
}

impl BeltSource for ConnectionBuffer {
    fn has_items(&self) -> bool {
        match self {
            Self::OutputStack(b) => b.has_items(),
            Self::OutputItem(b) => b.has_items(),
            // Input buffers are not sources
            Self::InputStack(_) | Self::InputItem(_) => false,
        }
    }

    fn pull_for_belt(&mut self, max_stacks: u32, config: &StackSizeConfig) -> Vec<MultiStack> {
        match self {
            Self::OutputStack(b) => b.pull_for_belt(max_stacks, config),
            Self::OutputItem(b) => b.pull_for_belt(max_stacks, config),
            // Input buffers are not sources
            Self::InputStack(_) | Self::InputItem(_) => Vec::new(),
        }
    }
}

/// Bespoke tombstoned SoA for all connection buffers in a segment: narrow
/// `u16` `ConnectionBufferId` keys, `PackedBitmap` liveness, and a
/// `Vec<ConnectionBuffer>` column. Provides O(1) buffer access by ID,
/// enabling simplified endpoint resolution and future parallel belt
/// execution.
///
/// # Slot-lifecycle invariant
///
/// The `remove`, `drain_and_remove`, and `allocate` methods are the only
/// sanctioned slot-lifecycle mutators and must honor the atomicity contract
/// documented in `crates/factory-core/src/utils/soa_lifecycle.rs` — this
/// keeps the per-slot generation sidecar atomic with liveness so wire
/// ingress (`Universe::validate_connection_buffer_ref`) cannot observe a torn
/// mid-mutation state.
///
/// `ConnectionBufferId` is a narrow `u16` slot index; the generation lives
/// only in the `generations` sidecar and is consulted only at wire ingress,
/// never on the internal hot path.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConnectionBufferArrays {
    /// The actual buffer storage.
    buffers: Vec<ConnectionBuffer>,
    /// Per-slot generation sidecar for wire-level ABA defense. Bumped on
    /// slot reuse in `allocate`; never read by internal `is_valid`.
    generations: Vec<ConnectionBufferGeneration>,
    /// Bitmap tracking which slots are alive.
    is_alive: PackedBitmap,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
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
            free_list: BTreeSet::new(),
            dead_count: 0,
        }
    }

    /// Creates buffer arrays with pre-allocated capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buffers: Vec::with_capacity(capacity),
            generations: Vec::with_capacity(capacity),
            is_alive: PackedBitmap::new(capacity),
            free_list: BTreeSet::new(),
            dead_count: 0,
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
    ///
    /// Slot-lifecycle mutator: touches `buffers`, `generations`, `is_alive`,
    /// `free_list`, and `dead_count` in a single body. On reuse the per-slot
    /// generation is bumped (wrapping) so the wire-level sidecar observes the
    /// reuse even though the returned id no longer carries the counter.
    pub(crate) fn allocate(&mut self, buffer: ConnectionBuffer) -> ConnectionBufferId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.buffers[idx] = buffer;
            self.is_alive.set(idx);
            self.dead_count -= 1;
            ConnectionBufferId(reuse_idx)
        } else {
            let idx = self.buffers.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "ConnectionBufferId space exhausted: append would mint the NONE sentinel"
            );
            self.buffers.push(buffer);
            self.generations.push(ConnectionBufferGeneration::ZERO);
            // Resize bitmap to accommodate new index
            if idx >= self.is_alive.len() {
                self.is_alive.resize(idx + 1);
            }
            self.is_alive.set(idx);
            ConnectionBufferId(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Allocates a router input (passthrough) buffer.
    pub fn allocate_input_stack(&mut self) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::input_stack())
    }

    /// Allocates a router output (passthrough) buffer.
    pub fn allocate_output_stack(&mut self) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::output_stack())
    }

    /// Allocates an input (batching sink) buffer.
    pub fn allocate_input_item(
        &mut self,
        config_id: SlotLimitConfigId,
        filter: BufferFilter,
    ) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::input_item(config_id, filter))
    }

    /// Allocates an output (batching source) buffer.
    ///
    /// `output_stack_size`: `Some(n)` = local override; `None` = use global `StackSizeConfig`.
    pub fn allocate_output_item(
        &mut self,
        config_id: SlotLimitConfigId,
        output_stack_size: Option<u16>,
        filter: BufferFilter,
    ) -> ConnectionBufferId {
        self.allocate(ConnectionBuffer::output_item(
            config_id,
            output_stack_size,
            filter,
        ))
    }

    /// Drains all items from a buffer and then deallocates the slot.
    ///
    /// Returns the items that were in the buffer, or `None` if the buffer
    /// was empty or the ID was invalid.
    pub fn drain_and_remove(&mut self, id: ConnectionBufferId) -> Option<Stack> {
        let items = self.get_mut(id)?.drain_items();
        self.remove(id);
        items
    }

    /// Removes a buffer by ID. Returns true if it was removed.
    ///
    /// Drops the previous buffer's heap (stacks, item accumulators) per
    /// the lifecycle contract in `soa_lifecycle.rs`, then delegates the
    /// `is_alive` / `dead_count` / `free_list` sequence to
    /// `TombstonedArrays::mark_removed`. Does not bump `generations[idx]`
    /// — the bump happens on reuse in `allocate`.
    pub fn remove(&mut self, id: ConnectionBufferId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        self.buffers[id.idx()] = ConnectionBuffer::empty_tombstone();
        self.mark_removed(id)
    }

    // Note: is_valid() is provided by TombstonedArrays trait

    // === Fast-path accessors for router hot loop ===
    //
    // These skip the generational `is_valid()` check and operate directly on the
    // buffer Vec by index. Safe to use when the caller holds ConnectionBufferIds
    // from RouterArrays FlatVecMaps, which are always kept in sync with the pool
    // by topology management. Avoids ~4 indirections per access (bitmap lookup,
    // generation compare, Option wrapping, enum re-match).

    /// Returns true if the input stack buffer at `id` contains an item.
    ///
    /// Fast path: skips generation check. Caller must ensure `id` is valid.
    #[inline]
    pub(crate) fn input_stack_has_item(&self, id: ConnectionBufferId) -> bool {
        match self.buffers.get(id.idx()) {
            Some(ConnectionBuffer::InputStack(b)) => b.has_item(),
            _ => false,
        }
    }

    /// Returns true if the output stack buffer at `id` is empty (has space).
    ///
    /// Fast path: skips generation check. Caller must ensure `id` is valid.
    #[inline]
    pub(crate) fn output_stack_is_empty(&self, id: ConnectionBufferId) -> bool {
        match self.buffers.get(id.idx()) {
            Some(ConnectionBuffer::OutputStack(b)) => b.is_empty(),
            _ => true,
        }
    }

    /// Takes the stack from an input stack buffer, returning it if present.
    ///
    /// Fast path: skips generation check. Caller must ensure `id` is valid.
    #[inline]
    pub(crate) fn take_input_stack(&mut self, id: ConnectionBufferId) -> Option<Stack> {
        match self.buffers.get_mut(id.idx()) {
            Some(ConnectionBuffer::InputStack(b)) => b.take(),
            _ => None,
        }
    }

    /// Puts a stack into an output stack buffer. Returns true if accepted.
    ///
    /// Fast path: skips generation check. Caller must ensure `id` is valid.
    #[inline]
    pub(crate) fn put_output_stack(&mut self, id: ConnectionBufferId, stack: Stack) -> bool {
        match self.buffers.get_mut(id.idx()) {
            Some(ConnectionBuffer::OutputStack(b)) => b.put(stack),
            _ => false,
        }
    }

    /// Puts a stack into an input stack buffer. Returns true if accepted.
    ///
    /// Fast path: skips generation check. Caller must ensure `id` is valid.
    #[inline]
    pub(crate) fn put_input_stack(&mut self, id: ConnectionBufferId, stack: Stack) -> bool {
        match self.buffers.get_mut(id.idx()) {
            Some(ConnectionBuffer::InputStack(b)) => b.put(stack),
            _ => false,
        }
    }

    /// Gets an immutable reference to a buffer by ID.
    pub(crate) fn get(&self, id: ConnectionBufferId) -> Option<&ConnectionBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get(id.idx())
    }

    /// Gets a mutable reference to a buffer by ID.
    pub(crate) fn get_mut(&mut self, id: ConnectionBufferId) -> Option<&mut ConnectionBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get_mut(id.idx())
    }

    /// Gets a mutable reference to a buffer as a BeltSource.
    pub fn source_mut(&mut self, id: ConnectionBufferId) -> Option<&mut dyn BeltSource> {
        self.get_mut(id).map(|b| b as &mut dyn BeltSource)
    }

    /// Checks if the output buffer at `id` has crossed its wake threshold.
    ///
    /// If the buffer is an output item buffer with a threshold set and its current
    /// item count is at or below the threshold, clears the threshold (one-shot)
    /// and returns `true`. Returns `false` in all other cases.
    pub(crate) fn check_and_clear_output_wake_threshold(&mut self, id: ConnectionBufferId) -> bool {
        let buffer = match self.get_mut(id) {
            Some(b) => b,
            None => return false,
        };
        let output = match buffer.as_output_item_mut() {
            Some(o) => o,
            None => return false,
        };
        let threshold = match output.wake_threshold() {
            Some(t) => t,
            None => return false,
        };
        if output.buffered_item_count() <= threshold {
            output.clear_wake_threshold();
            return true;
        }
        false
    }

    /// Checks if the input buffer at `id` has crossed its wake threshold.
    ///
    /// Returns:
    /// - `None`: no threshold was set (caller should use normal wake behavior)
    /// - `Some(false)`: threshold is active but not yet crossed (suppress wake)
    /// - `Some(true)`: threshold crossed and cleared (fire wake)
    pub(crate) fn check_and_clear_input_wake_threshold(
        &mut self,
        id: ConnectionBufferId,
    ) -> Option<bool> {
        let input = self.get_mut(id)?.as_input_item_mut()?;
        let threshold = input.wake_threshold()?;
        if input.buffered_item_count() >= threshold {
            input.clear_wake_threshold();
            Some(true)
        } else {
            Some(false)
        }
    }

    /// Gets mutable references to two distinct buffers simultaneously.
    ///
    /// Returns (None, None) if the IDs are the same or either is invalid.
    /// This is safe because we verify the indices are distinct before borrowing.
    pub(crate) fn get_pair_mut(
        &mut self,
        id1: ConnectionBufferId,
        id2: ConnectionBufferId,
    ) -> (Option<&mut ConnectionBuffer>, Option<&mut ConnectionBuffer>) {
        // Same ID = can't borrow twice
        if id1.0 == id2.0 {
            return (None, None);
        }

        // Check validity using indices directly to avoid borrow issues
        let idx1 = id1.idx();
        let idx2 = id2.idx();

        let valid1 = idx1 < self.buffers.len() && self.is_alive.get(idx1);
        let valid2 = idx2 < self.buffers.len() && self.is_alive.get(idx2);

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

    // =========================================================================
    // Query methods (encapsulate ConnectionBuffer dispatch)
    // =========================================================================

    /// Returns the buffered item count for any buffer variant.
    ///
    /// - Item buffers: returns the accumulated item count
    /// - Stack buffers: returns the stack's item count (0 if empty)
    ///
    /// Returns 0 if the ID is invalid.
    pub fn buffered_item_count(&self, id: ConnectionBufferId) -> u16 {
        let Some(buf) = self.get(id) else { return 0 };
        match buf {
            ConnectionBuffer::InputItem(b) => b.buffered_item_count(),
            ConnectionBuffer::OutputItem(b) => b.buffered_item_count(),
            ConnectionBuffer::InputStack(b) => b.item_count(),
            ConnectionBuffer::OutputStack(b) => b.item_count(),
        }
    }

    /// Returns the current item type stored in the buffer, if any.
    ///
    /// Returns `None` if the buffer is empty or the ID is invalid.
    pub fn current_item_type(&self, id: ConnectionBufferId) -> Option<ItemType> {
        let buf = self.get(id)?;
        match buf {
            ConnectionBuffer::InputItem(b) => b.current_item_type(),
            ConnectionBuffer::OutputItem(b) => b.current_item_type(),
            ConnectionBuffer::InputStack(b) => b.item_type(),
            ConnectionBuffer::OutputStack(b) => b.item_type(),
        }
    }

    /// Returns the buffer filter for item buffers.
    ///
    /// Returns `None` for invalid IDs or stack buffers (no filter concept).
    pub fn filter(&self, id: ConnectionBufferId) -> Option<BufferFilter> {
        let buf = self.get(id)?;
        match buf {
            ConnectionBuffer::InputItem(b) => Some(b.filter()),
            ConnectionBuffer::OutputItem(b) => Some(b.filter()),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => None,
        }
    }

    /// Returns true if the buffer is empty.
    ///
    /// Returns true if the ID is invalid.
    pub fn is_empty_buffer(&self, id: ConnectionBufferId) -> bool {
        let Some(buf) = self.get(id) else { return true };
        buf.is_empty()
    }

    /// Returns the buffered stack for stack buffers, or the equivalent for item buffers.
    ///
    /// - Stack buffers: returns the inner `Option<&Stack>`
    /// - Item buffers: returns the inner buffer stack
    ///
    /// Returns `None` if the buffer is empty or the ID is invalid.
    pub fn buffer_stack(&self, id: ConnectionBufferId) -> Option<&Stack> {
        let buf = self.get(id)?;
        match buf {
            ConnectionBuffer::InputItem(b) => b.buffer(),
            ConnectionBuffer::OutputItem(b) => b.buffer(),
            ConnectionBuffer::InputStack(b) => b.peek(),
            ConnectionBuffer::OutputStack(b) => b.peek(),
        }
    }

    /// Returns true if this buffer is an `InputItem` variant.
    pub fn is_input_item(&self, id: ConnectionBufferId) -> bool {
        matches!(self.get(id), Some(ConnectionBuffer::InputItem(_)))
    }

    /// Returns true if this buffer is an `OutputItem` variant.
    pub fn is_output_item(&self, id: ConnectionBufferId) -> bool {
        matches!(self.get(id), Some(ConnectionBuffer::OutputItem(_)))
    }

    /// Returns true if this buffer is an `InputStack` variant.
    pub fn is_input_stack(&self, id: ConnectionBufferId) -> bool {
        matches!(self.get(id), Some(ConnectionBuffer::InputStack(_)))
    }

    /// Returns true if this buffer is an `OutputStack` variant.
    pub fn is_output_stack(&self, id: ConnectionBufferId) -> bool {
        matches!(self.get(id), Some(ConnectionBuffer::OutputStack(_)))
    }

    /// Increments the item count in an item buffer (InputItem or OutputItem),
    /// resolving the per-item-type slot limit from the supplied registry.
    ///
    /// Returns the number of items that could not be accepted (leftover).
    /// Returns `item_count` unchanged if the ID is invalid or points to a stack buffer.
    pub fn inc_item_count(
        &mut self,
        id: ConnectionBufferId,
        item_type: ItemType,
        item_count: u16,
        registry: &SlotLimitConfigRegistry,
    ) -> u16 {
        let Some(buf) = self.get_mut(id) else {
            return item_count;
        };
        match buf {
            ConnectionBuffer::InputItem(b) => {
                let config = registry.get(b.slot_limit_config_id());
                b.inc_item_count(item_type, item_count, config)
            }
            ConnectionBuffer::OutputItem(b) => {
                let config = registry.get(b.slot_limit_config_id());
                b.inc_item_count(item_type, item_count, config)
            }
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => item_count,
        }
    }

    /// Puts a stack into a stack buffer (InputStack or OutputStack).
    ///
    /// Returns true if accepted, false if the buffer is full, wrong variant, or invalid ID.
    pub fn stack_buffer_put(&mut self, id: ConnectionBufferId, stack: Stack) -> bool {
        let Some(buf) = self.get_mut(id) else {
            return false;
        };
        match buf {
            ConnectionBuffer::InputStack(b) => b.put(stack),
            ConnectionBuffer::OutputStack(b) => b.put(stack),
            ConnectionBuffer::InputItem(_) | ConnectionBuffer::OutputItem(_) => false,
        }
    }

    // =========================================================================
    // Iteration and bulk operations
    // =========================================================================

    /// Iterates over all live buffer IDs.
    pub fn iter_ids(&self) -> impl Iterator<Item = ConnectionBufferId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(|idx| ConnectionBufferId(idx as u16))
    }

    /// Returns the total capacity (including dead slots).
    pub fn capacity(&self) -> usize {
        self.buffers.len()
    }

    /// Verifies the internal invariants of the buffer pool, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self, slot_limit_registry: &SlotLimitConfigRegistry) {
        // 1. Parallel array lengths match
        debug_assert_eq!(
            self.buffers.len(),
            self.generations.len(),
            "buffers.len()={} != generations.len()={}",
            self.buffers.len(),
            self.generations.len()
        );

        // 2. is_alive bitmap has sufficient capacity
        debug_assert!(
            self.is_alive.len() >= self.buffers.len(),
            "is_alive bitmap too small: len()={}, buffers.len()={}",
            self.is_alive.len(),
            self.buffers.len()
        );

        // 3. Free list: all indices are in-bounds and dead. Uniqueness is
        //    a BTreeSet invariant, so no duplicate check is needed.
        for &idx in &self.free_list {
            let idx_usize = idx as usize;
            debug_assert!(
                idx_usize < self.buffers.len(),
                "free_list contains out-of-bounds index {}",
                idx
            );
            debug_assert!(
                !self.is_alive.get(idx_usize),
                "free_list index {} is marked alive",
                idx
            );
        }

        // 4. dead_count matches free_list length
        debug_assert_eq!(
            self.dead_count,
            self.free_list.len(),
            "dead_count={} != free_list.len()={}",
            self.dead_count,
            self.free_list.len()
        );

        // 5. Alive count consistency
        let actual_alive = self.is_alive.iter_set_bits().count();
        let expected_alive = self.buffers.len() - self.dead_count;
        debug_assert_eq!(
            actual_alive, expected_alive,
            "alive bitmap count={} != buffers.len() - dead_count={}",
            actual_alive, expected_alive
        );

        // 6. Per-alive-buffer invariants
        for idx in self.is_alive.iter_set_bits() {
            match &self.buffers[idx] {
                ConnectionBuffer::InputItem(b) => {
                    let config = slot_limit_registry.get(b.slot_limit_config_id());
                    b.sanity_check(config);
                }
                ConnectionBuffer::OutputItem(b) => {
                    let config = slot_limit_registry.get(b.slot_limit_config_id());
                    b.sanity_check(config);
                }
                ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => {
                    // Stack buffers are trivially correct (Option<Stack>)
                }
            }
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _slot_limit_registry: &SlotLimitConfigRegistry) {}
}

// =============================================================================
// TombstonedArrays Trait Implementation
// =============================================================================

crate::utils::soa_macros::impl_tombstoned_arrays!(
    ConnectionBufferArrays,
    ConnectionBufferId,
    narrow,
    u16,
    generation = ConnectionBufferGeneration,
    columns = [buffers]
);

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression pin: registry-level `SlotLimitConfig` mutation
    /// is observed by every live buffer on the next call, with zero
    /// per-buffer refresh work. If buffers cached the resolved
    /// limit at allocation time, a config swap would silently go stale —
    /// this test trips on that.
    #[test]
    fn registry_set_propagates_to_existing_item_buffers_without_refresh() {
        let mut registry = SlotLimitConfigRegistry::new();
        let config_id = registry.add(SlotLimitConfig::new(10));

        // Allocate a buffer typed for item 1.
        let mut buf = InputItemBuffer::new(config_id, BufferFilter::Typed(1));

        // Initial limit reflects the registered config.
        assert_eq!(buf.item_limit(registry.get(config_id)), 10);

        // Fill to the original limit.
        let leftover = buf.try_accept_stack(
            &Stack {
                item_type: 1,
                item_count: 10,
            },
            registry.get(config_id),
        );
        assert_eq!(leftover, 0);
        assert_eq!(buf.buffered_item_count(), 10);

        // Swap the config in-place — old design needed
        // `refresh_buffer_limits` here; new design observes it on next read.
        assert!(registry.set(config_id, SlotLimitConfig::new(50)));

        // Item limit reflects the new config without any refresh call.
        assert_eq!(buf.item_limit(registry.get(config_id)), 50);

        // The buffer accepts up to the new limit on the next push.
        let leftover = buf.try_accept_stack(
            &Stack {
                item_type: 1,
                item_count: 40,
            },
            registry.get(config_id),
        );
        assert_eq!(leftover, 0, "new limit (50) should accept the extra 40");
        assert_eq!(buf.buffered_item_count(), 50);
    }

    #[test]
    fn connection_buffer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = ConnectionBufferArrays::new();
        let ids: Vec<_> = (0..10)
            .map(|_| arr.allocate(ConnectionBuffer::input_stack()))
            .collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        let new_id = arr.allocate(ConnectionBuffer::input_stack());
        assert_eq!(new_id.idx(), 5);
    }

    fn sample_stack(item_type: u16, count: u16) -> MultiStack {
        MultiStack::new(item_type, count)
    }

    // === InputItemBuffer tests ===

    #[test]
    fn accept_stack_respects_limit_and_type_for_input() {
        let limit = SlotLimitConfig::new(10);
        let mut buffer = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));

        let stack_a = sample_stack(1, 6);
        let stack_a_small = sample_stack(1, 4);
        let stack_b = sample_stack(2, 1);

        assert!(buffer.accept_multistack(&stack_a, &limit));
        assert_eq!(buffer.buffered_item_count(), 6);

        assert!(buffer.accept_multistack(&stack_a_small, &limit));
        assert_eq!(buffer.buffered_item_count(), 10);

        assert!(!buffer.accept_multistack(&sample_stack(1, 1), &limit));
        assert!(!buffer.accept_multistack(&stack_b, &limit));
    }

    #[test]
    fn item_filter_blocks_disallowed_items_for_output() {
        let limit = SlotLimitConfig::new(5);
        let mut buffer = OutputItemBuffer::new(SlotLimitConfigId(0), 3, BufferFilter::Typed(1));

        buffer.inc_item_count(1, 2, &limit);
        assert_eq!(buffer.buffered_item_count(), 2);
        assert_eq!(buffer.inc_item_count(2, 1, &limit), 1); // Should reject type 2
    }

    #[test]
    fn inc_item_count_respects_item_filter() {
        let limit = SlotLimitConfig::new(5);
        let mut buffer = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));

        let leftover = buffer.inc_item_count(2, 3, &limit);
        assert_eq!(leftover, 3);
        assert_eq!(buffer.buffered_item_count(), 0);
    }

    #[test]
    fn accept_multistack_counts_multiplicity() {
        let limit = SlotLimitConfig::new(10);
        let mut buffer = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        let stack = MultiStack::with_multiplicity(1, 2, 3);

        assert!(buffer.accept_multistack(&stack, &limit));
        assert_eq!(buffer.buffered_item_count(), 6);
    }

    #[test]
    fn taking_output_consumes_items() {
        let limit = SlotLimitConfig::new(6);
        let mut buffer = OutputItemBuffer::new(SlotLimitConfigId(0), 2, BufferFilter::Typed(3));
        buffer.inc_item_count(3, 5, &limit);

        let first = buffer.take_next_output(2).expect("stack available");
        assert_eq!(first.item_type, 3);
        assert_eq!(first.item_count, 2);
        assert_eq!(buffer.buffered_item_count(), 3);

        let second = buffer.take_next_output(2).expect("stack available");
        assert_eq!(second.item_count, 2);
        assert_eq!(buffer.buffered_item_count(), 1);

        let third = buffer.take_next_output(2).expect("stack available");
        assert_eq!(third.item_count, 1);
        assert!(buffer.is_empty());
    }

    // === inc_item_count zombie-buffer regression tests ===

    #[test]
    fn inc_item_count_zero_items_no_zombie_input() {
        let limit = SlotLimitConfig::new(10);
        let mut buffer = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        let leftover = buffer.inc_item_count(1, 0, &limit);
        assert_eq!(leftover, 0);
        assert!(buffer.is_empty());
    }

    #[test]
    fn inc_item_count_zero_items_no_zombie_output() {
        let limit = SlotLimitConfig::new(10);
        let mut buffer = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        let leftover = buffer.inc_item_count(1, 0, &limit);
        assert_eq!(leftover, 0);
        assert!(buffer.is_empty());
    }

    #[test]
    fn inc_item_count_partial_fill_input() {
        let limit = SlotLimitConfig::new(3);
        let mut buffer = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        let leftover = buffer.inc_item_count(1, 5, &limit);
        assert_eq!(leftover, 2);
        assert_eq!(buffer.buffered_item_count(), 3);
    }

    #[test]
    fn inc_item_count_partial_fill_output() {
        let limit = SlotLimitConfig::new(3);
        let mut buffer = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        let leftover = buffer.inc_item_count(1, 5, &limit);
        assert_eq!(leftover, 2);
        assert_eq!(buffer.buffered_item_count(), 3);
    }

    // === ConnectionBufferArrays tests ===

    #[test]
    fn allocate_and_access_buffers() {
        let mut buffers = ConnectionBufferArrays::new();

        let input_stack_id = buffers.allocate_input_stack();
        let output_stack_id = buffers.allocate_output_stack();
        let input_item_id =
            buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::RejectAll);
        let output_item_id =
            buffers.allocate_output_item(SlotLimitConfigId(0), Some(5), BufferFilter::RejectAll);

        assert_eq!(buffers.len(), 4);
        assert!(buffers.is_valid(input_stack_id));
        assert!(buffers.is_valid(output_stack_id));
        assert!(buffers.is_valid(input_item_id));
        assert!(buffers.is_valid(output_item_id));

        // Check variants
        assert!(
            buffers
                .get(input_stack_id)
                .unwrap()
                .as_input_stack()
                .is_some()
        );
        assert!(
            buffers
                .get(output_stack_id)
                .unwrap()
                .as_output_stack()
                .is_some()
        );
        assert!(
            buffers
                .get(input_item_id)
                .unwrap()
                .as_input_item()
                .is_some()
        );
        assert!(
            buffers
                .get(output_item_id)
                .unwrap()
                .as_output_item()
                .is_some()
        );
    }

    #[test]
    fn remove_and_reuse_slots() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_input_stack();
        let id2 = buffers.allocate_input_stack();
        assert_eq!(buffers.len(), 2);
        let gen_before = buffers.generation(id1.idx()).unwrap();

        // Remove first
        assert!(buffers.remove(id1));
        assert_eq!(buffers.len(), 1);
        // Narrow id: is_valid is a pure liveness check. A freed-without-reuse
        // slot reports not alive; the sibling slot is still alive.
        assert!(!buffers.is_valid(id1));
        assert!(buffers.is_valid(id2));

        // Allocate reuses slot and bumps the sidecar generation.
        let id3 = buffers.allocate_input_stack();
        assert_eq!(buffers.len(), 2);
        assert_eq!(id3.0, id1.0, "reused slot must share the index");
        let gen_after = buffers.generation(id3.idx()).unwrap();
        assert_eq!(gen_after, gen_before.bumped());

        // is_valid no longer distinguishes stale ids from fresh ones once the
        // slot has been reused — that is wire-ingress's job via the sidecar.
        // Both id1 and id3 alias the same live slot at the liveness layer.
        assert!(buffers.is_valid(id1));
        assert!(buffers.is_valid(id3));
    }

    #[test]
    fn get_pair_mut_distinct_indices() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_input_stack();
        let id2 = buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::RejectAll);

        let (buf1, buf2) = buffers.get_pair_mut(id1, id2);
        assert!(buf1.is_some());
        assert!(buf2.is_some());
    }

    #[test]
    fn get_pair_mut_same_index_returns_none() {
        let mut buffers = ConnectionBufferArrays::new();

        let id1 = buffers.allocate_input_stack();

        let (buf1, buf2) = buffers.get_pair_mut(id1, id1);
        assert!(buf1.is_none());
        assert!(buf2.is_none());
    }

    #[test]
    fn belt_sink_source_dispatch() {
        let limit = SlotLimitConfig::new(10);
        let mut buffers = ConnectionBufferArrays::new();

        // InputStack works as sink (via BeltSink trait)
        let input_stack_id = buffers.allocate_input_stack();
        {
            let buf = buffers.get_mut(input_stack_id).unwrap();
            let stack = Stack::new(1, 5);
            let input_stack = buf.as_input_stack_mut().unwrap();
            assert_eq!(input_stack.try_accept_stack(&stack), 0);
            // has_items returns false for inputs (not a source)
            assert!(!buf.has_items());
        }

        // OutputStack works as source only
        let output_stack_id = buffers.allocate_output_stack();
        {
            let buf = buffers.get_mut(output_stack_id).unwrap();
            let stack = Stack::new(1, 5);
            // Put directly via the inner type
            buf.as_output_stack_mut().unwrap().put(stack);
            assert!(buf.has_items());
        }

        // InputItem works as sink (via inherent method)
        let input_item_id =
            buffers.allocate_input_item(SlotLimitConfigId(0), BufferFilter::Typed(1));
        {
            let buf = buffers.get_mut(input_item_id).unwrap();
            let stack = Stack::new(1, 5);
            let input_item = buf.as_input_item_mut().unwrap();
            assert_eq!(input_item.try_accept_stack(&stack, &limit), 0);
            // has_items returns false for inputs (not a source)
            assert!(!buf.has_items());
        }

        // OutputItem works as source only
        let output_item_id =
            buffers.allocate_output_item(SlotLimitConfigId(0), Some(5), BufferFilter::RejectAll);
        {
            let buf = buffers.get_mut(output_item_id).unwrap();
            assert!(buf.as_output_item().is_some());
        }
    }
}
