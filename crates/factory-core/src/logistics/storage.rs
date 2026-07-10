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

use std::collections::BTreeMap;

use crate::logistics::buffer::BeltSource;
use crate::logistics::config::{SlotLimitConfig, StackSizeConfig};
use crate::logistics::{MultiStack, Stack};
use factory_types::{ItemType, SlotLimitConfigId, StorageId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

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
    /// Sum of `item_count` across every occupied slot. Carried so
    /// [`Storage::from_observed_state`] can reconstruct a Storage
    /// without re-summing the slots — the overlay's prediction path
    /// rebuilds Storage instances frequently.
    pub total_item_count: u32,
    /// Full slot array indexed by position. Length equals capacity.
    pub slots: Vec<Option<Stack>>,
    /// Sparse per-slot item filters, keyed by slot index (only non-`Any` slots
    /// have an entry; empty = all unfiltered). Carried so the render/overlay
    /// round-trip preserves slot locks and the client can render which slots are
    /// filtered.
    pub slot_filters: BTreeMap<u32, SlotFilter>,
    /// Index of the next slot that would be drained (`None` if empty).
    pub next_drain: Option<u32>,
    /// Index of the next slot that would be filled (`None` if full).
    pub next_fill: Option<u32>,
    /// The storage's slot-limit config id. Carried so render-overlay
    /// prediction (`docs/claude/overlay.md`, planned) can resolve
    /// per-item-type stack limits without locking the segment for
    /// every predicted op. Resolved against
    /// `Universe::slot_limit_registry()` at the call site.
    pub slot_limit_config_id: SlotLimitConfigId,
}

impl Default for ObservedStorageState {
    fn default() -> Self {
        Self {
            storage_id: StorageId::NONE,
            capacity: 0,
            mode: StorageMode::default(),
            occupied_count: 0,
            total_item_count: 0,
            slots: Vec::new(),
            slot_filters: BTreeMap::new(),
            next_drain: None,
            next_fill: None,
            slot_limit_config_id: SlotLimitConfigId::NONE,
        }
    }
}

/// Controls whether items are pulled from the front (FIFO) or back (LIFO) of storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum StorageMode {
    #[default]
    Fifo,
    Lifo,
}

/// Per-slot item filter — governs which item type may be stored in a given
/// slot. The storage analog of the connection-level
/// [`BufferFilter`](crate::logistics::buffer::BufferFilter), but it lives on
/// the storage slot itself (intrinsic to the container) rather than on a belt
/// connection.
///
/// **Contract:** the filter gates item *ingest* — `push` / `push_stacks` /
/// `set_slot` and the `can_accept` gate consult it; an item lands in slot `i`
/// only if `slot_filters[i].accepts(item)`. It does **not** eject items already
/// present when a filter is later changed (matches Factorio/DSP), and it does
/// **not** gate intra-storage relocation (`move_stack` / `split_stack` move
/// items that already passed a filter at insert).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SlotFilter {
    /// Accepts any item type (default — unfiltered; today's behavior).
    #[default]
    Any,
    /// Accepts only this item type (DSP / Terraria item-locked slot; the shape
    /// dimensional-storage pusher/puller endpoints use).
    Typed(ItemType),
    /// Accepts nothing (Factorio reserved/disabled slot).
    RejectAll,
}

impl SlotFilter {
    /// Whether an item of `item_type` may be stored in a slot with this filter.
    #[inline]
    pub fn accepts(self, item_type: ItemType) -> bool {
        match self {
            SlotFilter::Any => true,
            SlotFilter::Typed(t) => t == item_type,
            SlotFilter::RejectAll => false,
        }
    }
}

/// A storage container with fixed-size indexed slots.
///
/// Each slot can hold one `Stack` or be empty. Supports FIFO/LIFO extraction modes,
/// per-item-type stack limits, and player interaction APIs (move, split).
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct Storage {
    capacity: u32,
    /// Fixed-size slot array. Length always equals capacity.
    slots: Vec<Option<Stack>>,
    /// Sparse per-slot item filters, keyed by slot index. Only non-`Any` slots
    /// have an entry; an empty map = every slot unfiltered (the common case),
    /// so unfiltered storages add nothing to the snapshot / `state_hash`. The
    /// key is a stable slot position (storage never compacts — gaps persist), so
    /// a filter stays bound to its slot across drain/refill. Gates item ingest
    /// (`push`/`push_stacks`/`set_slot`/`can_accept`); see [`SlotFilter`].
    slot_filters: BTreeMap<u32, SlotFilter>,
    /// Cached count of occupied (`Some`) slots for O(1) queries.
    occupied_count: u32,
    /// Cached sum of all item counts across all slots for O(1) queries.
    total_item_count: u32,
    /// FIFO: scan-start for finding the next empty slot on push.
    fill_cursor: u32,
    /// FIFO: scan-start for finding the next occupied slot on pull.
    drain_cursor: u32,
    slot_limit_config_id: SlotLimitConfigId,
    mode: StorageMode,
    /// Local override for output stack size.
    /// `Some(n)` = use this fixed value; `None` = use global `StackSizeConfig`.
    output_stack_size_override: Option<u16>,
    became_non_empty: bool,
    became_non_full: bool,
}

impl Storage {
    /// Creates a new empty storage with the given capacity and slot limit config ID.
    pub fn new(capacity: u32, slot_limit_config_id: SlotLimitConfigId) -> Self {
        Self {
            capacity,
            slots: vec![None; capacity as usize],
            slot_filters: BTreeMap::new(),
            occupied_count: 0,
            total_item_count: 0,
            fill_cursor: 0,
            drain_cursor: 0,
            slot_limit_config_id,
            mode: StorageMode::Fifo,
            output_stack_size_override: None,
            // Initialize to true so newly-created storages with pre-loaded
            // items trigger downstream wake on first execution.
            became_non_empty: true,
            became_non_full: true,
        }
    }

    /// Releases the slot buffer and resets bookkeeping to zero.
    ///
    /// Called by `StorageArrays::remove` on tombstoned slots to drop the
    /// `Vec<Option<Stack>>` allocation so dead slots don't bloat
    /// `UniverseSnapshot` payloads or retain heap across the lifetime of the
    /// container. The slot stays positionally addressable (the owning
    /// `Vec<Storage>` length is unchanged), but reads through it are
    /// gated by `is_alive` on the parent. `StorageArrays::add` overwrites
    /// the slot on reuse, so post-tombstone contents never leak into a
    /// fresh allocation.
    pub(crate) fn clear_for_tombstone(&mut self) {
        self.capacity = 0;
        self.slots = Vec::new();
        self.slot_filters = BTreeMap::new();
        self.occupied_count = 0;
        self.total_item_count = 0;
        self.fill_cursor = 0;
        self.drain_cursor = 0;
        self.slot_limit_config_id = SlotLimitConfigId::default();
        self.mode = StorageMode::Fifo;
        self.output_stack_size_override = None;
        self.became_non_empty = false;
        self.became_non_full = false;
    }

    /// Creates a storage with pre-populated slots placed at indices 0..n.
    pub fn with_contents(
        capacity: u32,
        slot_limit_config_id: SlotLimitConfigId,
        initial_contents: Vec<Stack>,
    ) -> Self {
        let mut storage = Self::new(capacity, slot_limit_config_id);
        for (i, stack) in initial_contents.into_iter().enumerate() {
            if (i as u32) < capacity {
                storage.total_item_count += stack.item_count as u32;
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

    /// Returns the slot limit config ID for this storage.
    pub fn slot_limit_config_id(&self) -> SlotLimitConfigId {
        self.slot_limit_config_id
    }

    /// Replaces the slot limit config ID (e.g., for tier upgrades).
    pub fn set_slot_limit_config_id(&mut self, id: SlotLimitConfigId) {
        self.slot_limit_config_id = id;
    }

    /// The [`SlotFilter`] on slot `index` (`Any` if unfiltered / out of bounds).
    pub fn slot_filter(&self, index: usize) -> SlotFilter {
        self.slot_filters
            .get(&(index as u32))
            .copied()
            .unwrap_or(SlotFilter::Any)
    }

    /// The sparse per-slot filter map, keyed by slot index. Only non-`Any` slots
    /// have an entry; an empty map means every slot is unfiltered.
    pub fn slot_filters(&self) -> &BTreeMap<u32, SlotFilter> {
        &self.slot_filters
    }

    /// Sets the [`SlotFilter`] on slot `index` (no-op if out of bounds).
    ///
    /// Does not eject items already in the slot — the filter gates future ingest
    /// only (see [`SlotFilter`]). Stored sparsely: setting `Any` removes the
    /// entry, so unfiltered slots cost nothing.
    pub fn set_slot_filter(&mut self, index: usize, filter: SlotFilter) {
        if index >= self.capacity as usize {
            return;
        }
        if filter == SlotFilter::Any {
            self.slot_filters.remove(&(index as u32));
        } else {
            self.slot_filters.insert(index as u32, filter);
        }
    }

    /// Whether slot `index` accepts `item_type` under its [`SlotFilter`].
    /// Fast-paths the unfiltered (no entry) common case to `true`.
    #[inline]
    fn slot_accepts(&self, index: usize, item_type: ItemType) -> bool {
        self.slot_filters
            .get(&(index as u32))
            .is_none_or(|f| f.accepts(item_type))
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
        self.total_item_count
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
            total_item_count: self.total_item_count,
            slots: self.slots.clone(),
            slot_filters: self.slot_filters.clone(),
            next_drain: self.next_drain_index(),
            next_fill: self.next_fill_index(),
            slot_limit_config_id: self.slot_limit_config_id,
        }
    }

    /// Reconstruct a `Storage` from a snapshot taken via
    /// [`Self::observe`]. Used by the render-overlay's prediction
    /// path so all six storage ops (pull + the 5 write ops) share
    /// one apply path: the overlay constructs a temp Storage, runs
    /// the existing `Storage::*` method, captures the result, then
    /// drops the temp. Storage methods stay the single source of
    /// truth for arithmetic — overlay can never drift from sim
    /// apply because they call the same code.
    ///
    /// **Defaults reflect overlay-side use, not a general-purpose
    /// re-construction**: `output_stack_size_override` is `None`
    /// (overlay never reads it; the cached observed state doesn't
    /// carry it either) and `became_*` flags are `false` (sim-side
    /// wake bookkeeping the overlay doesn't drive). A future
    /// non-overlay caller that needs those would extend
    /// [`ObservedStorageState`] and pass them through.
    ///
    /// **Cursor reconstruction**: `fill_cursor` and `drain_cursor`
    /// are set from `next_fill` / `next_drain` (defaulting to 0
    /// when the storage is full / empty). For FIFO mode, this is
    /// functionally equivalent to the original raw cursor — the
    /// next pull/push from a reconstructed Storage finds the same
    /// slot as the original would have. For LIFO mode, cursors are
    /// unused at apply time. The
    /// `from_observed_state_round_trip_preserves_observation`
    /// test below confirms `s.observe() ==
    /// from_observed_state(&s.observe()).observe()` for a
    /// sampling of states reachable by sim ops.
    pub fn from_observed_state(observed: &ObservedStorageState) -> Self {
        let cap = observed.capacity;
        let drain_cursor = observed.next_drain.unwrap_or(0);
        let fill_cursor = observed.next_fill.unwrap_or(0);
        // The reconstructed slots vec must equal `capacity` in length;
        // observed.slots is built that way by `observe`, but defend
        // against a malformed input by clipping/padding.
        let mut slots = observed.slots.clone();
        slots.resize(cap as usize, None);
        // Drop any filter keyed past the (possibly clipped) capacity — defends
        // against a malformed observed input, mirroring the slots resize above.
        let mut slot_filters = observed.slot_filters.clone();
        slot_filters.retain(|&idx, _| idx < cap);
        Self {
            capacity: cap,
            slots,
            slot_filters,
            occupied_count: observed.occupied_count,
            total_item_count: observed.total_item_count,
            fill_cursor,
            drain_cursor,
            slot_limit_config_id: observed.slot_limit_config_id,
            mode: observed.mode,
            output_stack_size_override: None,
            became_non_empty: false,
            became_non_full: false,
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

    /// Like [`find_next_empty_from`](Self::find_next_empty_from) but skips empty
    /// slots whose [`SlotFilter`] rejects `item_type` (FIFO fill, filter-aware).
    fn find_next_acceptable_empty_from(&self, start: u32, item_type: ItemType) -> Option<u32> {
        for i in 0..self.capacity {
            let idx = (start + i) % self.capacity;
            if self.slots[idx as usize].is_none() && self.slot_accepts(idx as usize, item_type) {
                return Some(idx);
            }
        }
        None
    }

    /// Like [`find_next_empty_after`](Self::find_next_empty_after) but skips
    /// empty slots whose [`SlotFilter`] rejects `item_type` (LIFO fill).
    fn find_next_acceptable_empty_after(&self, start: u32, item_type: ItemType) -> Option<u32> {
        for i in 1..self.capacity {
            let idx = (start + i) % self.capacity;
            if self.slots[idx as usize].is_none() && self.slot_accepts(idx as usize, item_type) {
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

    /// Returns the index of the most recently filled slot, if any.
    fn most_recent_slot_index(&self) -> Option<u32> {
        match self.mode {
            StorageMode::Fifo => {
                if self.occupied_count == 0 || self.capacity == 0 {
                    None
                } else if self.fill_cursor == 0 {
                    Some(self.capacity - 1)
                } else {
                    Some(self.fill_cursor - 1)
                }
            }
            StorageMode::Lifo => self.find_highest_occupied(),
        }
    }

    /// Try to merge items into existing slots of the same type.
    ///
    /// Fast path: checks the most recently filled slot (zero-overhead for consecutive
    /// same-type pushes). Slow path: scans all slots for same-type partial stacks,
    /// only triggered when the most recent slot is a different type.
    fn try_merge_on_push(
        &mut self,
        item_type: ItemType,
        mut remaining: u16,
        stack_limit: u16,
    ) -> u16 {
        if remaining == 0 || self.occupied_count == 0 {
            return remaining;
        }

        // Fast path: most recent slot
        let recent_idx = self.most_recent_slot_index();
        if let Some(idx) = recent_idx
            && let Some(ref mut slot) = self.slots[idx as usize]
            && slot.item_type == item_type
        {
            let space = stack_limit.saturating_sub(slot.item_count);
            if space > 0 {
                let to_add = remaining.min(space);
                slot.item_count += to_add;
                remaining -= to_add;
                if remaining == 0 {
                    return 0;
                }
            }
        }

        // Slow path: scan all slots for same-type partial stacks.
        // FIFO scans forward (consolidate near drain cursor first),
        // LIFO scans backward (consolidate near top-of-stack first).
        macro_rules! scan_merge {
            ($range:expr) => {
                for i in $range {
                    if Some(i) == recent_idx {
                        continue;
                    }
                    if let Some(ref mut slot) = self.slots[i as usize]
                        && slot.item_type == item_type
                    {
                        let space = stack_limit.saturating_sub(slot.item_count);
                        if space > 0 {
                            let to_add = remaining.min(space);
                            slot.item_count += to_add;
                            remaining -= to_add;
                            if remaining == 0 {
                                return 0;
                            }
                        }
                    }
                }
            };
        }
        match self.mode {
            StorageMode::Fifo => scan_merge!(0..self.capacity),
            StorageMode::Lifo => scan_merge!((0..self.capacity).rev()),
        }

        remaining
    }

    // =========================================================================
    // Push
    // =========================================================================

    /// Pushes items into storage, merging with existing stacks when possible.
    ///
    /// Returns the number of items that could not be stored (due to capacity limits).
    pub fn push(&mut self, item_type: ItemType, item_count: u16, config: &SlotLimitConfig) -> u16 {
        let stack_limit = config.get(item_type);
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
                    let Some(idx) =
                        self.find_next_acceptable_empty_from(self.fill_cursor, item_type)
                    else {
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
                        self.find_next_acceptable_empty_after(t, item_type)
                    } else {
                        self.find_next_acceptable_empty_from(0, item_type)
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

        self.total_item_count += (item_count - remaining) as u32;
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
        let mut total_pulled: u32 = 0;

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
                    total_pulled += to_take as u32;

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
                    total_pulled += to_take as u32;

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

        self.total_item_count -= total_pulled;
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
    pub fn set_slot(
        &mut self,
        index: usize,
        stack: Stack,
        config: &SlotLimitConfig,
    ) -> Option<Stack> {
        if index >= self.capacity as usize {
            return Some(stack);
        }

        // Filter gate: a slot locked to another item (or RejectAll) refuses the
        // placement — leave the slot untouched and hand the stack back.
        if !self.slot_accepts(index, stack.item_type) {
            return Some(stack);
        }

        match &self.slots[index] {
            Some(existing) => {
                if existing.item_type == stack.item_type {
                    let limit = config.get(stack.item_type);
                    let existing = self.slots[index].as_mut().unwrap();
                    let space = limit.saturating_sub(existing.item_count);
                    if space >= stack.item_count {
                        existing.item_count += stack.item_count;
                        self.total_item_count += stack.item_count as u32;
                        None
                    } else {
                        existing.item_count = limit;
                        self.total_item_count += space as u32;
                        Some(Stack::new(stack.item_type, stack.item_count - space))
                    }
                } else {
                    let displaced = self.slots[index].unwrap();
                    self.slots[index] = Some(stack);
                    self.total_item_count += stack.item_count as u32;
                    self.total_item_count -= displaced.item_count as u32;
                    Some(displaced)
                }
            }
            None => {
                self.slots[index] = Some(stack);
                self.occupied_count += 1;
                self.total_item_count += stack.item_count as u32;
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
        if let Some(ref stack) = taken {
            self.occupied_count -= 1;
            self.total_item_count -= stack.item_count as u32;
            self.maybe_reset_cursors();
        }
        taken
    }

    /// Returns true if this storage has room for `quantity` items of
    /// `item_type` given the slot limit `config`. Read-only counterpart to
    /// `push`: counts headroom in same-type partial stacks plus empty slots.
    /// Used by compiled-mode segment execution to pre-check exit-side push
    /// availability so a blocked exit is caught before the push is attempted.
    pub fn can_accept(&self, item_type: ItemType, quantity: u16, config: &SlotLimitConfig) -> bool {
        if quantity == 0 {
            return true;
        }
        let stack_limit = config.get(item_type) as u32;
        let mut headroom: u32 = 0;
        for (i, slot) in self.slots.iter().enumerate() {
            match slot {
                Some(stack) if stack.item_type == item_type => {
                    headroom += stack_limit.saturating_sub(stack.item_count as u32);
                }
                // Empty slots only contribute headroom if their filter accepts
                // the item (an empty `Typed(other)` / `RejectAll` slot is not
                // usable for this item — matches the filter-aware push fill).
                None if self.slot_accepts(i, item_type) => {
                    headroom += stack_limit;
                }
                _ => {}
            }
            if headroom >= quantity as u32 {
                return true;
            }
        }
        headroom >= quantity as u32
    }

    /// Read-only multi-item admission check: replays a sequence of pushes on a
    /// throwaway clone and reports whether they all land. Returns `None` when
    /// the whole sequence fits with zero remainder, or `Some(item_type)` for
    /// the first push that would overflow.
    ///
    /// This is the cumulative counterpart to [`can_accept`](Self::can_accept):
    /// distinct item types pushed into one storage share its empty slots, so a
    /// per-item-type `can_accept` loop double-counts that shared headroom and
    /// can accept a set that overflows in aggregate (#225). Cloning and
    /// replaying [`push`](Self::push) reuses the exact fill logic (partial-stack
    /// merge, then filter-aware empty-slot placement, honouring stack limits and
    /// FIFO/LIFO mode), so the admission verdict can never drift from the
    /// executor.
    ///
    /// `pushes` MUST be supplied in the order the executor will push them. Order
    /// is load-bearing once slot filters make empty slots non-fungible — two
    /// item types contending for one shared slot fit in one order and overflow
    /// in the other — so replaying the executor's exact order makes the verdict
    /// exact: a `None` result guarantees the real pushes leave zero remainder
    /// (it never false-accepts). Used by compiled-mode segment execution to
    /// pre-check the whole per-storage exit-push set before any side effect.
    pub fn can_accept_all(
        &self,
        pushes: impl IntoIterator<Item = (ItemType, u16)>,
        config: &SlotLimitConfig,
    ) -> Option<ItemType> {
        let mut sim = self.clone();
        for (item_type, count) in pushes {
            if sim.push(item_type, count, config) > 0 {
                return Some(item_type);
            }
        }
        None
    }

    /// Drains exactly `quantity` items of `item_type` from storage.
    ///
    /// Returns `true` on success, `false` if insufficient items of that type
    /// (in which case storage is unchanged). Used by callers that don't have
    /// a separate availability proof; compiled-mode segment execution uses
    /// [`Storage::take_items_of_type_unchecked`] instead, since its outer
    /// cumulative pre-check already proves availability.
    pub fn take_items_of_type(&mut self, item_type: ItemType, quantity: u16) -> bool {
        if quantity == 0 {
            return true;
        }
        if self.item_count(item_type) < quantity as u32 {
            return false;
        }
        self.take_items_of_type_unchecked(item_type, quantity);
        true
    }

    /// Like [`take_items_of_type`] but without the precondition check.
    ///
    /// **Caller must ensure** `self.item_count(item_type) >= quantity` before
    /// calling. Used by compiled-mode segment execution where an outer
    /// cumulative pre-check has already proved feasibility per-storage —
    /// rechecking inside the drain would be a redundant O(slots) scan.
    /// Calling without the precondition can leave storage in an inconsistent
    /// state in release builds (debug builds will panic via the trailing
    /// `debug_assert_eq!`).
    ///
    /// [`take_items_of_type`]: Self::take_items_of_type
    pub fn take_items_of_type_unchecked(&mut self, item_type: ItemType, quantity: u16) {
        if quantity == 0 {
            return;
        }
        let mut remaining = quantity;
        for slot in self.slots.iter_mut() {
            if remaining == 0 {
                break;
            }
            let take = match slot.as_mut() {
                Some(stack) if stack.item_type == item_type => {
                    let amount = remaining.min(stack.item_count);
                    stack.item_count -= amount;
                    amount
                }
                _ => 0,
            };
            if take > 0 {
                remaining -= take;
                self.total_item_count -= take as u32;
                if slot.as_ref().is_some_and(|s| s.item_count == 0) {
                    *slot = None;
                    self.occupied_count -= 1;
                }
            }
        }
        self.maybe_reset_cursors();
        debug_assert_eq!(
            remaining, 0,
            "take_items_of_type_unchecked called without sufficient items \
             of type {item_type}; precondition violated"
        );
    }

    /// Pushes multiple stacks into storage. Returns any stacks that could not fit.
    pub fn push_stacks(&mut self, stacks: &[Stack], config: &SlotLimitConfig) -> Vec<Stack> {
        let mut overflow = Vec::new();
        for stack in stacks {
            let leftover = self.push(stack.item_type, stack.item_count, config);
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
    pub fn move_stack(
        &mut self,
        from_index: usize,
        to_index: usize,
        config: &SlotLimitConfig,
    ) -> Option<Stack> {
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
                let limit = config.get(from_stack.item_type);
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
    pub fn split_stack(
        &mut self,
        from_index: usize,
        count: u16,
        to_index: usize,
        config: &SlotLimitConfig,
    ) -> Option<Stack> {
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
                let limit = config.get(item_type);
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
    pub fn sanity_check(&self, config: &SlotLimitConfig) {
        // 1. Slot count matches capacity
        debug_assert_eq!(
            self.slots.len(),
            self.capacity as usize,
            "slots.len()={} != capacity={}",
            self.slots.len(),
            self.capacity
        );

        // 1b. Every per-slot filter is keyed within capacity.
        debug_assert!(
            self.slot_filters.keys().all(|&idx| idx < self.capacity),
            "slot_filters has a key >= capacity={}",
            self.capacity
        );

        // 2–4. Single-pass: verify occupied_count, total_item_count, and per-slot invariants.
        let mut actual_occupied: u32 = 0;
        let mut actual_total: u32 = 0;
        for (i, slot) in self.slots.iter().enumerate() {
            if let Some(stack) = slot {
                actual_occupied += 1;
                actual_total += stack.item_count as u32;
                // Non-zero item count
                debug_assert!(
                    stack.item_count > 0,
                    "slot[{}] has item_type={} but item_count=0",
                    i,
                    stack.item_type
                );
                // Stack limit respected
                let limit = config.get(stack.item_type);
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
        debug_assert_eq!(
            self.occupied_count, actual_occupied,
            "occupied_count={} != actual={}",
            self.occupied_count, actual_occupied
        );
        debug_assert_eq!(
            self.total_item_count, actual_total,
            "total_item_count={} != actual={}",
            self.total_item_count, actual_total
        );

        // 5. Cursor bounds (when capacity > 0)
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

        // 6. When empty, cursors should be 0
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
    pub fn sanity_check(&self, _config: &SlotLimitConfig) {}
}

// =========================================================================
// Belt Integration
// =========================================================================

impl Storage {
    /// Tries to accept a single stack into this storage given the slot limit config.
    ///
    /// Pushes items in a single pass (merge + place), avoiding a separate capacity scan.
    /// Tries to accept a single stack into this storage given the slot limit config.
    ///
    /// Returns the number of items that could **not** be stored (leftover).
    /// `0` means the entire stack was accepted. A non-zero value means storage
    /// merged what it could into existing slots but had no room for the rest.
    pub(crate) fn try_accept_stack_with_config(
        &mut self,
        stack: &Stack,
        config: &SlotLimitConfig,
    ) -> u16 {
        let stack_limit = config.get(stack.item_type);
        if stack.item_count > stack_limit {
            return stack.item_count;
        }

        let was_empty = self.is_empty();

        let leftover = self.push_with_limit(stack.item_type, stack.item_count, stack_limit);

        if was_empty && !self.is_empty() {
            self.became_non_empty = true;
        }

        leftover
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

    /// Config ID for the u16::MAX slot-limit config used across these tests.
    const TEST_CFG: SlotLimitConfigId = SlotLimitConfigId(0);

    fn cfg(limit: u16) -> SlotLimitConfig {
        SlotLimitConfig::new(limit)
    }

    // =========================================================================
    // Shared Config Tests
    // =========================================================================

    #[test]
    fn shared_config_id_across_storages() {
        let config = SlotLimitConfig::new(10);
        let config_id = SlotLimitConfigId(42);
        let mut storage_a = Storage::new(5, config_id);
        let mut storage_b = Storage::new(5, config_id);

        // Both respect the shared limit
        storage_a.push(1, 25, &config);
        storage_b.push(1, 25, &config);
        assert_eq!(storage_a.used_slots(), 3); // 10 + 10 + 5
        assert_eq!(storage_b.used_slots(), 3);

        // Same config ID
        assert_eq!(
            storage_a.slot_limit_config_id(),
            storage_b.slot_limit_config_id()
        );
    }

    // =========================================================================
    // Constructor Tests
    // =========================================================================

    #[test]
    fn new_storage_is_empty() {
        let storage = Storage::new(10, TEST_CFG);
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
        let storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 10), s(2, 20)]);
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
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        let leftover = storage.push(1, 32, &c);
        assert_eq!(leftover, 0);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 32);
        assert_eq!(storage.slots()[0], Some(s(1, 32)));
    }

    #[test]
    fn push_merges_with_previous_slot() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.push(1, 32, &c);
        storage.push(1, 16, &c);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 48);
        assert_eq!(storage.slots()[0], Some(s(1, 48)));
    }

    #[test]
    fn push_creates_new_slot_when_previous_full() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.push(1, 64, &c);
        storage.push(1, 10, &c);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 74);
    }

    #[test]
    fn push_creates_new_slot_for_different_type() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.push(1, 32, &c);
        storage.push(2, 20, &c);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 32);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn push_respects_capacity() {
        let c = cfg(64);
        let mut storage = Storage::new(2, TEST_CFG);
        storage.push(1, 64, &c);
        storage.push(2, 64, &c);
        let leftover = storage.push(3, 10, &c);
        assert_eq!(leftover, 10);
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_splits_across_multiple_slots() {
        let c = cfg(10);
        let mut storage = Storage::new(5, TEST_CFG);
        let leftover = storage.push(1, 25, &c);
        assert_eq!(leftover, 0);
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    #[test]
    fn push_advances_fill_cursor() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        assert_eq!(storage.fill_cursor(), 0);
        storage.push(1, 10, &c);
        assert_eq!(storage.fill_cursor(), 1);
        storage.push(2, 20, &c);
        assert_eq!(storage.fill_cursor(), 2);
    }

    #[test]
    fn custom_stack_limits_affect_push() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.push(1, 25, &config);
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    // =========================================================================
    // Pull Tests (FIFO)
    // =========================================================================

    #[test]
    fn pull_fifo_extracts_from_drain_cursor() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20), s(2, 30)]);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 10);
        assert_eq!(storage.item_count(1), 10);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn pull_fifo_advances_drain_cursor() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 10), s(2, 30)]);

        storage.pull(1, 10); // Takes all of slot 0
        assert_eq!(storage.drain_cursor(), 1);
        assert_eq!(storage.slots()[0], None);
    }

    #[test]
    fn pull_fifo_emits_partial_stack_at_slot_boundary() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 15), s(2, 30)]);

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
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 100)]);
        let stacks = storage.pull(2, 10);
        assert_eq!(stacks.len(), 2);
        assert_eq!(storage.item_count(1), 80);
    }

    #[test]
    fn pull_across_different_item_types() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 8), s(2, 20)]);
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
        let mut storage = Storage::new(5, TEST_CFG);
        let stacks = storage.pull(5, 10);
        assert!(stacks.is_empty());
    }

    #[test]
    fn pull_clears_empty_slots() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 10)]);
        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert!(storage.is_empty());
        assert_eq!(storage.used_slots(), 0);
    }

    #[test]
    fn pull_with_small_stack_size() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 50)]);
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
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10)]);
        storage.pull(1, 10);
        assert_eq!(storage.drain_cursor(), 0);
        assert_eq!(storage.fill_cursor(), 0);
    }

    // =========================================================================
    // Pull Tests (LIFO)
    // =========================================================================

    #[test]
    fn pull_lifo_extracts_from_highest() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20), s(2, 30)]);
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
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10), s(2, 20), s(3, 30)]);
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
        let c = cfg(64);
        let mut storage = Storage::new(3, TEST_CFG);
        // Fill all slots
        storage.push(1, 10, &c); // slot 0
        storage.push(2, 10, &c); // slot 1
        storage.push(3, 10, &c); // slot 2
        assert_eq!(storage.fill_cursor(), 0); // Wrapped

        // Drain slot 0
        storage.pull(1, 10);
        assert_eq!(storage.drain_cursor(), 1);

        // Push new item: should go to slot 0 (fill_cursor wraps)
        storage.push(4, 10, &c);
        assert_eq!(storage.slots()[0], Some(s(4, 10)));
    }

    #[test]
    fn fifo_drain_wraps_and_finds_items() {
        let mut storage = Storage::new(4, TEST_CFG);
        // Place items at slots 2 and 3
        storage.slots[2] = Some(s(1, 10));
        storage.slots[3] = Some(s(2, 20));
        storage.occupied_count = 2;
        storage.total_item_count = 30;
        storage.drain_cursor = 2;

        let stacks = storage.pull(2, 64);
        assert_eq!(stacks.len(), 2);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[1].item_type, 2);
    }

    #[test]
    fn fifo_reset_on_empty() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.push(1, 10, &c);
        storage.push(2, 10, &c);
        // fill_cursor is now 2, drain_cursor is 0
        storage.pull(2, 10); // Drain both
        assert_eq!(storage.fill_cursor(), 0);
        assert_eq!(storage.drain_cursor(), 0);
    }

    #[test]
    fn fifo_drain_skips_gaps() {
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10), s(2, 20), s(3, 30)]);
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
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.set_mode(StorageMode::Lifo);
        storage.push(1, 10, &c); // Should go to slot 0
        assert_eq!(storage.slots()[0], Some(s(1, 10)));

        storage.push(2, 20, &c); // Should go to slot 1
        assert_eq!(storage.slots()[1], Some(s(2, 20)));
    }

    #[test]
    fn lifo_push_merges_with_top() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        storage.set_mode(StorageMode::Lifo);
        storage.push(1, 10, &c);
        storage.push(1, 20, &c);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.slots()[0], Some(s(1, 30)));
    }

    // =========================================================================
    // set_slot Tests
    // =========================================================================

    #[test]
    fn set_slot_swap_different_type() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20), s(2, 30)]);
        let displaced = storage.set_slot(0, s(3, 10), &c);
        assert_eq!(displaced, Some(s(1, 20)));
        assert_eq!(storage.slots()[0], Some(s(3, 10)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn set_slot_merge_same_type_fully() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20)]);
        let overflow = storage.set_slot(0, s(1, 30), &c);
        assert_eq!(overflow, None);
        assert_eq!(storage.slots()[0], Some(s(1, 50)));
    }

    #[test]
    fn set_slot_merge_same_type_with_overflow() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 40)]);
        let overflow = storage.set_slot(0, s(1, 30), &c);
        assert_eq!(overflow, Some(s(1, 6)));
        assert_eq!(storage.slots()[0], Some(s(1, 64)));
    }

    #[test]
    fn set_slot_merge_respects_custom_stack_limit() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 8)]);
        let overflow = storage.set_slot(0, s(1, 5), &config);
        assert_eq!(overflow, Some(s(1, 3)));
        assert_eq!(storage.slots()[0], Some(s(1, 10)));
    }

    #[test]
    fn set_slot_places_at_exact_empty_index() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20)]);
        let result = storage.set_slot(5, s(2, 15), &c);
        assert_eq!(result, None);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.slots()[5], Some(s(2, 15))); // At exact index
        assert_eq!(storage.slots()[1], None); // Gaps preserved
    }

    #[test]
    fn set_slot_out_of_bounds_rejects() {
        let c = cfg(64);
        let mut storage = Storage::new(2, TEST_CFG);
        let result = storage.set_slot(5, s(3, 5), &c);
        assert_eq!(result, Some(s(3, 5)));
        assert_eq!(storage.used_slots(), 0);
    }

    // =========================================================================
    // take_slot Tests
    // =========================================================================

    #[test]
    fn take_slot_removes_without_shifting() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20), s(2, 30)]);
        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(s(1, 20)));
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.slots()[0], None); // Now empty (no shift)
        assert_eq!(storage.slots()[1], Some(s(2, 30))); // Stays at index 1
    }

    #[test]
    fn take_slot_empty_index_returns_none() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20)]);
        let taken = storage.take_slot(5);
        assert_eq!(taken, None);
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn take_slot_last_item_empties_storage() {
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 20)]);
        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(s(1, 20)));
        assert!(storage.is_empty());
    }

    // =========================================================================
    // push_stacks Tests
    // =========================================================================

    #[test]
    fn push_stacks_all_fit() {
        let c = cfg(64);
        let mut storage = Storage::new(10, TEST_CFG);
        let overflow = storage.push_stacks(&[s(1, 20), s(2, 30)], &c);
        assert!(overflow.is_empty());
        assert_eq!(storage.item_count(1), 20);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn push_stacks_partial_overflow() {
        let c = cfg(64);
        let mut storage = Storage::new(2, TEST_CFG);
        let overflow = storage.push_stacks(&[s(1, 20), s(2, 30), s(3, 10)], &c);
        assert_eq!(overflow.len(), 1);
        assert_eq!(overflow[0], s(3, 10));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_stacks_respects_stack_limits() {
        let c = cfg(10);
        let mut storage = Storage::new(10, TEST_CFG);
        let overflow = storage.push_stacks(&[s(1, 25)], &c);
        assert!(overflow.is_empty());
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    // =========================================================================
    // move_stack Tests
    // =========================================================================

    #[test]
    fn move_stack_to_empty_slot() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20)]);
        let result = storage.move_stack(0, 3, &c);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], None);
        assert_eq!(storage.slots()[3], Some(s(1, 20)));
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn move_stack_merge_same_type() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(1, 30)]);
        let result = storage.move_stack(0, 1, &c);
        assert_eq!(result, None); // Full merge
        assert_eq!(storage.slots()[0], None);
        assert_eq!(storage.slots()[1], Some(s(1, 50)));
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn move_stack_merge_with_overflow() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 40), s(1, 40)]);
        let result = storage.move_stack(0, 1, &c);
        assert_eq!(result, Some(s(1, 16))); // 40+40=80, limit 64, overflow 16
        assert_eq!(storage.slots()[0], Some(s(1, 16)));
        assert_eq!(storage.slots()[1], Some(s(1, 64)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn move_stack_swap_different_type() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(2, 30)]);
        let result = storage.move_stack(0, 1, &c);
        assert_eq!(result, Some(s(2, 30)));
        assert_eq!(storage.slots()[0], Some(s(2, 30)));
        assert_eq!(storage.slots()[1], Some(s(1, 20)));
    }

    #[test]
    fn move_stack_from_empty_is_noop() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        let result = storage.move_stack(0, 1, &c);
        assert_eq!(result, None);
    }

    #[test]
    fn move_stack_same_index_is_noop() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20)]);
        let result = storage.move_stack(0, 0, &c);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 20)));
    }

    // =========================================================================
    // split_stack Tests
    // =========================================================================

    #[test]
    fn split_stack_to_empty_slot() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20)]);
        let result = storage.split_stack(0, 8, 2, &c);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 12)));
        assert_eq!(storage.slots()[2], Some(s(1, 8)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn split_stack_merge_same_type() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(1, 10)]);
        let result = storage.split_stack(0, 5, 1, &c);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 15)));
        assert_eq!(storage.slots()[1], Some(s(1, 15)));
    }

    #[test]
    fn split_stack_merge_overflow() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(1, 60)]);
        let result = storage.split_stack(0, 10, 1, &c);
        // Target has 60, limit 64, space=4. Can only place 4, overflow 6.
        assert_eq!(result, Some(s(1, 6)));
        assert_eq!(storage.slots()[0], Some(s(1, 16))); // 20 - 4 = 16
        assert_eq!(storage.slots()[1], Some(s(1, 64)));
    }

    #[test]
    fn split_stack_different_type_rejected() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(2, 30)]);
        let result = storage.split_stack(0, 5, 1, &c);
        assert_eq!(result, None); // Rejected silently
        // Nothing changed
        assert_eq!(storage.slots()[0], Some(s(1, 20)));
        assert_eq!(storage.slots()[1], Some(s(2, 30)));
    }

    #[test]
    fn split_stack_invalid_count_rejected() {
        let c = cfg(64);
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20)]);
        // Can't split 0
        assert_eq!(storage.split_stack(0, 0, 2, &c), None);
        // Can't split entire stack
        assert_eq!(storage.split_stack(0, 20, 2, &c), None);
        // Can't split more than stack
        assert_eq!(storage.split_stack(0, 25, 2, &c), None);
        assert_eq!(storage.slots()[0], Some(s(1, 20))); // Unchanged
    }

    #[test]
    fn split_stack_from_empty_is_noop() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        let result = storage.split_stack(0, 5, 1, &c);
        assert_eq!(result, None);
    }

    // =========================================================================
    // next_drain/next_fill Tests
    // =========================================================================

    #[test]
    fn next_drain_fifo_follows_cursor() {
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10), s(2, 20)]);
        assert_eq!(storage.next_drain_index(), Some(0));
        storage.pull(1, 10); // Drain slot 0
        assert_eq!(storage.next_drain_index(), Some(1));
    }

    #[test]
    fn next_drain_lifo_finds_highest() {
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10), s(2, 20)]);
        storage.set_mode(StorageMode::Lifo);
        assert_eq!(storage.next_drain_index(), Some(1));
    }

    #[test]
    fn next_fill_fifo_follows_cursor() {
        let c = cfg(64);
        let mut storage = Storage::new(5, TEST_CFG);
        assert_eq!(storage.next_fill_index(), Some(0));
        storage.push(1, 10, &c);
        assert_eq!(storage.next_fill_index(), Some(1));
    }

    #[test]
    fn next_fill_lifo_after_top() {
        let mut storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 10), s(2, 20)]);
        storage.set_mode(StorageMode::Lifo);
        assert_eq!(storage.next_fill_index(), Some(2));
    }

    #[test]
    fn next_drain_empty_is_none() {
        let storage = Storage::new(5, TEST_CFG);
        assert_eq!(storage.next_drain_index(), None);
    }

    #[test]
    fn next_fill_full_is_none() {
        let storage = Storage::with_contents(2, TEST_CFG, vec![s(1, 10), s(2, 20)]);
        assert_eq!(storage.next_fill_index(), None);
    }

    // =========================================================================
    // observe Tests
    // =========================================================================

    #[test]
    fn observe_returns_full_slot_array() {
        let storage = Storage::with_contents(5, TEST_CFG, vec![s(1, 20), s(2, 30)]);
        let state = storage.observe(StorageId::new(0));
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
        let storage = Storage::new(5, TEST_CFG);
        let state = storage.observe(StorageId::new(0));
        assert_eq!(state.capacity, 5);
        assert_eq!(state.occupied_count, 0);
        assert!(state.slots.iter().all(|s| s.is_none()));
        assert_eq!(state.next_drain, None);
        assert_eq!(state.next_fill, Some(0));
    }

    // =========================================================================
    // Stack Consolidation Tests
    // =========================================================================

    #[test]
    fn push_consolidates_across_type_gap_fifo() {
        let c = cfg(100);
        let mut storage = Storage::new(10, TEST_CFG);
        storage.push(1, 50, &c);
        storage.push(2, 50, &c);
        storage.push(1, 50, &c);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 100);
        assert_eq!(storage.item_count(2), 50);
        assert_eq!(storage.slots()[0], Some(s(1, 100)));
        assert_eq!(storage.slots()[1], Some(s(2, 50)));
    }

    #[test]
    fn push_consolidates_across_type_gap_lifo() {
        let c = cfg(100);
        let mut storage = Storage::new(10, TEST_CFG);
        storage.set_mode(StorageMode::Lifo);
        storage.push(1, 50, &c);
        storage.push(2, 50, &c);
        storage.push(1, 50, &c);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 100);
        assert_eq!(storage.item_count(2), 50);
        assert_eq!(storage.slots()[0], Some(s(1, 100)));
        assert_eq!(storage.slots()[1], Some(s(2, 50)));
    }

    #[test]
    fn push_consolidation_partial_merge() {
        let c = cfg(100);
        let mut storage = Storage::new(10, TEST_CFG);
        storage.push(1, 90, &c);
        storage.push(2, 50, &c);
        storage.push(1, 20, &c);
        // A(90) absorbs 10, remaining 10 goes to new slot
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 110);
        assert_eq!(storage.slots()[0], Some(s(1, 100)));
        assert_eq!(storage.slots()[1], Some(s(2, 50)));
        assert_eq!(storage.slots()[2], Some(s(1, 10)));
    }

    #[test]
    #[allow(clippy::cognitive_complexity)]
    fn push_consolidation_multiple_partial_slots_fifo() {
        let c = cfg(100);
        // Set up two partial A slots with a B gap via with_contents
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 60), s(2, 50), s(1, 60)]);
        // Push A(70): fast path fills slot 2 (most recent, 40 space),
        // FIFO slow path scans forward → fills slot 0 (30)
        storage.push(1, 70, &c);
        assert_eq!(storage.item_count(1), 190);
        assert_eq!(storage.slots()[0], Some(s(1, 90)));
        assert_eq!(storage.slots()[2], Some(s(1, 100)));
        assert_eq!(storage.used_slots(), 3);
    }

    #[test]
    #[allow(clippy::cognitive_complexity)]
    fn push_consolidation_multiple_partial_slots_lifo() {
        let c = cfg(100);
        // Same layout: [A(60), B(50), A(60)]
        let mut storage = Storage::with_contents(10, TEST_CFG, vec![s(1, 60), s(2, 50), s(1, 60)]);
        storage.set_mode(StorageMode::Lifo);
        // Push A(10): fast path checks slot 2 (highest occupied, A(60)), merges → A(70).
        // No slow path needed (remaining=0).
        storage.push(1, 10, &c);
        assert_eq!(storage.slots()[0], Some(s(1, 60))); // untouched
        assert_eq!(storage.slots()[2], Some(s(1, 70)));

        // Push B(10): fast path checks slot 2 (A(70)), type mismatch.
        // LIFO slow path scans backward → finds slot 1 (B(50)) first, merges → B(60).
        storage.push(2, 10, &c);
        assert_eq!(storage.slots()[1], Some(s(2, 60)));

        // Push A(50): fast path checks slot 2 (A(70)), merges 30 → A(100), remaining=20.
        // LIFO slow path scans backward → skips slot 2 (recent), finds slot 0 (A(60)), merges 20.
        storage.push(1, 50, &c);
        assert_eq!(storage.slots()[2], Some(s(1, 100)));
        assert_eq!(storage.slots()[0], Some(s(1, 80)));
    }

    #[test]
    fn push_consolidation_no_room() {
        let c = cfg(100);
        let mut storage = Storage::new(10, TEST_CFG);
        storage.push(1, 100, &c); // slot 0: A(100) - full
        storage.push(2, 50, &c); // slot 1: B(50)
        storage.push(1, 10, &c); // no room in A slot, new slot
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.slots()[0], Some(s(1, 100)));
        assert_eq!(storage.slots()[1], Some(s(2, 50)));
        assert_eq!(storage.slots()[2], Some(s(1, 10)));
    }

    #[test]
    fn try_accept_stack_merges_with_existing() {
        let config = cfg(100);
        let config_id = SlotLimitConfigId(0);
        // A(60) at slot 0, B(50) at slot 1, 3 free slots (capacity 5)
        let mut storage = Storage::with_contents(5, config_id, vec![s(1, 60), s(2, 50)]);
        let stack = Stack::new(1, 40);
        // First push merges into slot 0 (60 + 40 = 100), no new slot used.
        assert_eq!(storage.try_accept_stack_with_config(&stack, &config), 0);
        assert_eq!(storage.free_slots(), 3);
    }

    #[test]
    fn try_accept_stack_no_merge_for_different_type() {
        let config = cfg(100);
        let config_id = SlotLimitConfigId(0);
        let mut storage = Storage::with_contents(5, config_id, vec![s(1, 60), s(2, 50)]);
        let stack = Stack::new(3, 40);
        // No merge candidates for type 3 — uses an empty slot.
        assert_eq!(storage.try_accept_stack_with_config(&stack, &config), 0);
        assert_eq!(storage.free_slots(), 2);
    }

    #[test]
    fn try_accept_stack_fills_to_capacity() {
        let config = cfg(100);
        let config_id = SlotLimitConfigId(0);
        // A(60), B(50), A(60) — 2 free slots (capacity 5)
        let mut storage = Storage::with_contents(5, config_id, vec![s(1, 60), s(2, 50), s(1, 60)]);
        let stack = Stack::new(1, 40);
        // Keep accepting until full.
        let mut count = 0;
        while storage.try_accept_stack_with_config(&stack, &config) == 0 {
            count += 1;
            assert!(count < 100, "infinite loop");
        }
        // Should have accepted at least 2 (merge into partial slots) + more from free slots.
        assert!(count >= 4);
        assert_eq!(storage.free_slots(), 0);
    }

    #[test]
    fn try_accept_stack_partial_merge() {
        let config = cfg(100);
        let config_id = SlotLimitConfigId(0);
        // Full storage: A(80) in slot 0, B(100) in slot 1 (capacity 2, no free slots)
        let mut storage = Storage::with_contents(2, config_id, vec![s(1, 80), s(2, 100)]);
        assert_eq!(storage.free_slots(), 0);
        let stack = Stack::new(1, 40);
        // Can merge 20 items into slot 0 (80 + 20 = 100), but 20 remain (no free slots).
        let leftover = storage.try_accept_stack_with_config(&stack, &config);
        assert_eq!(leftover, 20);
        // Slot 0 was topped up to 100.
        assert_eq!(storage.total_item_count(), 80 + 20 + 100);
    }

    // =========================================================================
    // from_observed_state round-trip
    //
    // Sample storages reachable by sequences of sim ops (push / pull /
    // set_slot / move / split / take), then verify
    // `s.observe() == Storage::from_observed_state(&s.observe()).observe()`.
    // The load-bearing safety net for PR4's overlay strategy: temp-Storage
    // construction in the value resolver MUST round-trip through observe
    // or predicted state will diverge from authoritative apply.
    // =========================================================================

    /// Drive `storage` through a deterministic sequence of mixed ops
    /// to produce a non-trivial state reachable from sim. Each op
    /// uses `config_a` as the slot-limit config for the items
    /// involved; the caller owns the post-driver Storage for the
    /// round-trip assertion.
    fn drive_storage_for_roundtrip(storage: &mut Storage, config_a: &SlotLimitConfig) {
        // Push some items, pull some out, set a slot, move/split a stack.
        storage.push(1, 30, config_a);
        storage.push(2, 40, config_a);
        storage.push(1, 25, config_a);
        let _ = storage.pull(1, 20);
        let _ = storage.set_slot(0, s(3, 15), config_a);
        let _ = storage.move_stack(1, 5, config_a);
        let _ = storage.split_stack(2, 10, 6, config_a);
        let _ = storage.take_slot(3);
    }

    fn assert_observe_roundtrips(storage: &Storage) {
        let storage_id = StorageId::new(7);
        let observed = storage.observe(storage_id);
        let reconstructed = Storage::from_observed_state(&observed);
        let observed2 = reconstructed.observe(storage_id);
        assert_eq!(
            observed, observed2,
            "Storage::from_observed_state(&s.observe()).observe() != s.observe(); \
             cursor reconstruction or field plumbing broke"
        );
    }

    #[test]
    fn from_observed_state_roundtrips_empty_fifo() {
        let cfg = cfg(64);
        let storage = Storage::new(20, SlotLimitConfigId(0));
        assert_observe_roundtrips(&storage);
        let _ = cfg;
    }

    #[test]
    fn from_observed_state_roundtrips_full_fifo() {
        let cfg64 = cfg(64);
        let mut storage = Storage::new(5, SlotLimitConfigId(0));
        // Fill every slot.
        for _ in 0..5 {
            storage.push(1, 64, &cfg64);
        }
        assert_observe_roundtrips(&storage);
    }

    #[test]
    fn from_observed_state_roundtrips_partial_fifo() {
        let cfg64 = cfg(64);
        let mut storage = Storage::new(20, SlotLimitConfigId(0));
        drive_storage_for_roundtrip(&mut storage, &cfg64);
        assert_observe_roundtrips(&storage);
    }

    #[test]
    fn from_observed_state_roundtrips_lifo() {
        let cfg64 = cfg(64);
        let mut storage = Storage::new(20, SlotLimitConfigId(0));
        storage.set_mode(StorageMode::Lifo);
        drive_storage_for_roundtrip(&mut storage, &cfg64);
        assert_observe_roundtrips(&storage);
    }

    /// After reconstruction, the same op sequence on the reconstructed
    /// Storage must produce the same observed state as on the original.
    /// Confirms not just one-shot round-trip but op-evolution
    /// equivalence — the load-bearing property the overlay relies on.
    #[test]
    fn from_observed_state_op_evolution_equivalence() {
        let cfg64 = cfg(64);
        let mut original = Storage::new(20, SlotLimitConfigId(0));
        drive_storage_for_roundtrip(&mut original, &cfg64);
        let storage_id = StorageId::new(0);
        let observed = original.observe(storage_id);
        let mut reconstructed = Storage::from_observed_state(&observed);
        // Run another sequence of ops on both.
        let _ = original.pull(2, 30);
        let _ = original.push(2, 50, &cfg64);
        let _ = original.set_slot(7, s(1, 20), &cfg64);

        let _ = reconstructed.pull(2, 30);
        let _ = reconstructed.push(2, 50, &cfg64);
        let _ = reconstructed.set_slot(7, s(1, 20), &cfg64);

        assert_eq!(
            original.observe(storage_id),
            reconstructed.observe(storage_id),
            "post-op observed state must match between original and reconstructed",
        );
    }

    // =========================================================================
    // Per-slot filters
    // =========================================================================

    #[test]
    fn slot_filter_default_is_any_and_accepts_everything() {
        let cfg = cfg(64);
        let st = Storage::new(2, TEST_CFG);
        assert_eq!(st.slot_filter(0), SlotFilter::Any);
        assert_eq!(st.slot_filter(1), SlotFilter::Any);
        assert!(st.can_accept(7, 1, &cfg));
        assert!(st.can_accept(99, 1, &cfg));
    }

    #[test]
    fn typed_slot_accepts_only_matching_type() {
        let cfg = cfg(64);
        // A capacity-1 endpoint locked to item 5 (the dimensional pusher/puller shape).
        let mut st = Storage::new(1, TEST_CFG);
        st.set_slot_filter(0, SlotFilter::Typed(5));
        assert_eq!(st.slot_filter(0), SlotFilter::Typed(5));

        // Matching item is accepted.
        assert_eq!(st.push(5, 10, &cfg), 0);
        assert_eq!(st.item_count(5), 10);

        // Non-matching item is rejected wholesale.
        let mut other = Storage::new(1, TEST_CFG);
        other.set_slot_filter(0, SlotFilter::Typed(5));
        assert_eq!(other.push(6, 10, &cfg), 10);
        assert!(other.is_empty());

        // can_accept reflects the filter.
        assert!(other.can_accept(5, 1, &cfg));
        assert!(!other.can_accept(6, 1, &cfg));
    }

    #[test]
    fn reject_all_slot_accepts_nothing() {
        let cfg = cfg(64);
        let mut st = Storage::new(1, TEST_CFG);
        st.set_slot_filter(0, SlotFilter::RejectAll);
        assert_eq!(st.push(5, 10, &cfg), 10);
        assert!(st.is_empty());
        assert!(!st.can_accept(5, 1, &cfg));
    }

    // =========================================================================
    // can_accept_all (multi-item admission, #225)
    // =========================================================================

    /// The admission verdict must never drift from a real run of `push`: for
    /// every (storage shape, ordered push set), `can_accept_all` returns `None`
    /// iff replaying the same pushes leaves zero remainder. Covers FIFO/LIFO,
    /// filtered slots, partial pre-contents, same-type splits, and multi-type
    /// contention in one sweep.
    #[test]
    fn can_accept_all_agrees_with_push_replay() {
        let cfg = cfg(64);

        // Replays `pushes` on a clone and returns total leftover.
        let replay = |base: &Storage, pushes: &[(ItemType, u16)]| -> u32 {
            let mut sim = base.clone();
            pushes
                .iter()
                .map(|&(it, q)| sim.push(it, q, &cfg) as u32)
                .sum()
        };

        let lifo = || {
            let mut s = Storage::new(3, TEST_CFG);
            s.set_mode(StorageMode::Lifo);
            s
        };
        let any_then_typed = || {
            let mut s = Storage::new(2, TEST_CFG);
            s.set_slot_filter(1, SlotFilter::Typed(1));
            s
        };
        let typed_then_any = || {
            let mut s = Storage::new(2, TEST_CFG);
            s.set_slot_filter(0, SlotFilter::Typed(1));
            s
        };

        let shapes: Vec<Storage> = vec![
            Storage::new(1, TEST_CFG),
            Storage::new(3, TEST_CFG),
            lifo(),
            any_then_typed(),
            typed_then_any(),
            Storage::with_contents(3, TEST_CFG, vec![s(1, 40)]),
        ];
        let seqs: Vec<Vec<(ItemType, u16)>> = vec![
            vec![(1, 64), (2, 64)],
            vec![(2, 64), (1, 64)],
            vec![(1, 30), (1, 40)],
            vec![(1, 64), (2, 64), (1, 64)],
            vec![(1, 200)],
            vec![(1, 20), (2, 20), (3, 20)],
        ];

        for base in &shapes {
            for seq in &seqs {
                let verdict = base.can_accept_all(seq.iter().copied(), &cfg);
                let leftover = replay(base, seq);
                assert_eq!(
                    verdict.is_none(),
                    leftover == 0,
                    "can_accept_all disagreed with push replay: base_slots={:?} seq={:?} \
                     verdict={:?} leftover={}",
                    base.slots(),
                    seq,
                    verdict,
                    leftover,
                );
            }
        }
    }

    /// The #225 core: two item types pushed into one shared slot each pass a
    /// per-item `can_accept` (each counts the same empty slot as headroom), but
    /// the cumulative `can_accept_all` rejects — the second push has no slot.
    #[test]
    fn can_accept_all_rejects_shared_slot_double_overflow() {
        let cfg = cfg(64);
        let st = Storage::new(1, TEST_CFG);
        // Per-item, each type "fits" the one empty slot.
        assert!(st.can_accept(1, 64, &cfg));
        assert!(st.can_accept(2, 64, &cfg));
        // Cumulatively they do not: the second type overflows the single slot.
        assert_eq!(st.can_accept_all([(1, 64), (2, 64)], &cfg), Some(2));
    }

    /// Filters make empty slots non-fungible, so the fit verdict depends on push
    /// order. `can_accept_all` replays the caller's exact order, so it returns
    /// the true verdict for each order and never false-accepts — while a
    /// per-item `can_accept` accepts the overflowing order outright.
    #[test]
    fn can_accept_all_is_order_exact_under_filters() {
        let cfg = cfg(64);
        // slot0 = Any, slot1 = Typed(1). Type 1 may use either slot; type 2 may
        // use only slot0 (Any). FIFO fills from cursor 0.
        let mut st = Storage::new(2, TEST_CFG);
        st.set_slot_filter(1, SlotFilter::Typed(1));

        // A per-item check accepts both — the naive double-accept.
        assert!(st.can_accept(1, 64, &cfg));
        assert!(st.can_accept(2, 64, &cfg));

        // Pushing type 1 first: it grabs slot0 (Any), stranding type 2 (which
        // cannot use the Typed(1) slot) → overflow.
        assert_eq!(st.can_accept_all([(1, 64), (2, 64)], &cfg), Some(2));
        // Pushing type 2 first: it takes slot0 (Any), type 1 lands in slot1
        // (Typed(1)) → the identical push set now fits.
        assert_eq!(st.can_accept_all([(2, 64), (1, 64)], &cfg), None);

        // The verdicts match what real pushes do in each order (never drift).
        let mut a_first = st.clone();
        assert!(a_first.push(1, 64, &cfg) == 0 && a_first.push(2, 64, &cfg) > 0);
        let mut b_first = st.clone();
        assert!(b_first.push(2, 64, &cfg) == 0 && b_first.push(1, 64, &cfg) == 0);
    }

    #[test]
    fn push_skips_filtered_empty_slots_fifo() {
        let cfg = cfg(64);
        let mut st = Storage::new(3, TEST_CFG); // FIFO
        st.set_slot_filter(0, SlotFilter::Typed(99)); // only item 99
        st.set_slot_filter(1, SlotFilter::RejectAll); // nothing
        // slot 2 stays Any.
        // Item 5 may only land in slot 2 (cap 64) → 64 stored, 36 overflow.
        assert_eq!(st.push(5, 100, &cfg), 36);
        assert_eq!(st.item_count(5), 64);
        assert!(st.slots()[0].is_none());
        assert!(st.slots()[1].is_none());
        assert!(st.slots()[2].is_some());
    }

    #[test]
    fn lifo_push_respects_slot_filters() {
        let cfg = cfg(64);
        let mut st = Storage::new(3, TEST_CFG);
        st.set_mode(StorageMode::Lifo);
        st.set_slot_filter(2, SlotFilter::Typed(99)); // top slot refuses item 5
        // Only slots 0 and 1 accept item 5: 2 * 64 = 128 stored, rest overflows.
        assert_eq!(st.push(5, 200, &cfg), 200 - 128);
        assert_eq!(st.item_count(5), 128);
        assert!(st.slots()[2].is_none());
    }

    #[test]
    fn set_slot_respects_filter() {
        let cfg = cfg(64);
        let mut st = Storage::new(2, TEST_CFG);
        st.set_slot_filter(1, SlotFilter::Typed(3));
        // Wrong type → returned unplaced, slot untouched.
        assert_eq!(st.set_slot(1, s(7, 5), &cfg), Some(s(7, 5)));
        assert!(st.slots()[1].is_none());
        // Matching type → placed.
        assert_eq!(st.set_slot(1, s(3, 5), &cfg), None);
        assert_eq!(st.item_count(3), 5);
    }

    #[test]
    fn slot_filter_change_does_not_eject_and_merge_follows_contents() {
        let cfg = cfg(64);
        let mut st = Storage::new(1, TEST_CFG);
        assert_eq!(st.push(5, 10, &cfg), 0);
        // Lock the (occupied) slot to a different type — existing items stay.
        st.set_slot_filter(0, SlotFilter::Typed(99));
        assert_eq!(st.item_count(5), 10);
        // Topping off the existing same-type stack still merges: ingest into an
        // occupied slot follows the slot's current contents, not the filter.
        assert_eq!(st.push(5, 20, &cfg), 0);
        assert_eq!(st.item_count(5), 30);
        // A different item cannot open this (now occupied) slot.
        assert_eq!(st.push(7, 3, &cfg), 3);
    }

    #[test]
    fn observe_round_trip_preserves_slot_filters() {
        let cfg = cfg(64);
        let mut st = Storage::new(3, TEST_CFG);
        st.set_slot_filter(0, SlotFilter::Typed(5));
        st.set_slot_filter(1, SlotFilter::RejectAll);
        // slot 2 stays Any.
        assert_eq!(st.push(5, 7, &cfg), 0); // lands in slot 0
        let id = StorageId::new(0);
        let observed = st.observe(id);
        let reconstructed = Storage::from_observed_state(&observed);
        assert_eq!(st.observe(id), reconstructed.observe(id));
        assert_eq!(reconstructed.slot_filter(0), SlotFilter::Typed(5));
        assert_eq!(reconstructed.slot_filter(1), SlotFilter::RejectAll);
        assert_eq!(reconstructed.slot_filter(2), SlotFilter::Any);
    }
}
