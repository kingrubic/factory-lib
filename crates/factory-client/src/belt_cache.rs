//! Belt position caching for efficient rendering.
//!
//! This module provides client-local caching of belt item positions for efficient
//! per-frame rendering. Instead of re-iterating belt item queues every frame,
//! positions are cached at sync points and computed using SIMD-friendly operations.
//!
//! # Design
//!
//! Belt state changes infrequently (only on wake events), but item positions change
//! continuously by a predictable formula:
//!
//! ```text
//! current_distance = base_distance - (elapsed_ticks * speed)
//! ```
//!
//! This module caches base positions on wake events in Structure-of-Arrays (SoA) layout
//! for SIMD-friendly batch subtraction. Per-frame interpolated distances are computed
//! into a caller-provided scratch buffer via [`BeltCacheEntry::distances_into`] — keeping
//! reads `&self`-clean so the render path does not need `&mut` on the whole cache tree.
//!
//! Items with multiplicity > 1 are expanded into individual entries at adjacent positions,
//! spaced by `ITEM_SIZE`. This simplifies rendering code by eliminating multiplicity handling.
//!
//! # Usage
//!
//! ```ignore
//! use factory_client::RenderTick;
//!
//! // After running a tick
//! let entities = segment.run(networks);
//!
//! // Sync executed belts to cache
//! belt_cache.sync_executed(&entities.belts, &segment.belts, segment.current_tick());
//!
//! // Per-frame: reuse a scratch Vec across belts; `distances_into` takes `&self`
//! let render = RenderTick::new(current_tick, frame_fraction);
//! let mut scratch = Vec::new();
//! if let Some(entry) = belt_cache.get(belt_id) {
//!     let distances = entry.distances_into(render, &mut scratch);
//!     let item_types = entry.item_types();
//!
//!     for i in 0..entry.num_stacks() {
//!         let distance = distances[i];
//!         let item_type = item_types[i];
//!         // Render item at distance...
//!     }
//! }
//! ```

use factory_core::logistics::Belt;
use factory_types::{BeltDistance, BeltId, BeltSpeed, ITEM_SIZE, ItemType, Ticks};
use std::collections::HashMap;
use std::fmt;

use crate::RenderTick;

/// Per-belt cache of item positions for efficient rendering.
///
/// Uses Structure-of-Arrays (SoA) layout for SIMD-friendly distance computation.
/// Interpolated distances are computed on demand into a caller-provided scratch
/// buffer via [`Self::distances_into`] — the entry itself holds only the base
/// (post-sync) state, keeping all readers `&self`-flavoured.
///
/// Items with multiplicity > 1 from the source `Belt` are expanded into separate
/// entries at adjacent positions (spaced by `ITEM_SIZE`), simplifying rendering code.
///
/// ## Stalled Belt Handling
///
/// When a belt has items at the front with no output to drain them, the `is_stalled`
/// flag is set. Renderers can use this to display stall indicators. Interpolation
/// uses a clamping algorithm: each item moves forward by `elapsed * speed` but is
/// clamped to be at least `ITEM_SIZE` behind the previous item. This produces smooth
/// compression of trailing items toward the front group.
#[derive(Debug, Clone)]
pub struct BeltCacheEntry {
    /// Belt ID for correlation.
    belt_id: BeltId,
    /// Tick when positions were last synced from authoritative Belt.
    sync_tick: Ticks,
    /// Belt speed (distance per tick) for interpolation.
    speed: BeltSpeed,
    /// Belt length (for bounds checking).
    length: BeltDistance,
    /// Whether the belt is stalled (items at front, can't move forward).
    /// When true, interpolation is disabled and items stay at synced positions.
    is_stalled: bool,

    // SoA layout for base values (populated on sync)
    // Items with multiplicity > 1 are expanded into separate entries
    base_distances: Vec<u32>,
    item_types: Vec<ItemType>,
    item_counts: Vec<u16>,

    /// Logical start index into SoA arrays. Items before this index have been
    /// consumed from the front and are logically removed without shifting.
    start_idx: usize,

    /// Last synced `run_gen` from Belt. Used for idempotent sync (skip if matching).
    last_synced_run_gen: u64,
    /// Last synced `direct_access_gen` from Belt. Mismatch forces full rescan.
    last_synced_direct_access_gen: u64,
}

impl BeltCacheEntry {
    /// Creates a new cache entry for a belt.
    pub fn new(belt_id: BeltId) -> Self {
        Self {
            belt_id,
            sync_tick: 0,
            speed: 0,
            length: 0,
            is_stalled: false,
            base_distances: Vec::new(),
            item_types: Vec::new(),
            item_counts: Vec::new(),
            start_idx: 0,
            last_synced_run_gen: u64::MAX,
            last_synced_direct_access_gen: u64::MAX,
        }
    }

    /// Syncs from authoritative Belt state using a four-path dispatch:
    ///
    /// 1. **Full rescan** – `direct_access_gen` mismatch (user interaction or first sync)
    /// 2. **Skip** – `run_gen` matches (already synced this execution, idempotent)
    /// 3. **Advance only** – no items entered or left; interpolation handles it, just
    ///    recompute `is_stalled`
    /// 4. **Incremental** – O(k) update for k items entering back / leaving front
    ///
    /// Items with multiplicity > 1 are expanded into separate entries at adjacent
    /// positions (spaced by `ITEM_SIZE`).
    pub fn sync(&mut self, belt: &Belt, tick: Ticks) {
        // Path 1: Direct access detected → full O(n) rescan.
        // Also handles first-ever sync via sentinel init (u64::MAX != 0).
        if belt.direct_access_gen() != self.last_synced_direct_access_gen {
            self.full_sync(belt, tick);
            self.last_synced_run_gen = belt.run_gen();
            self.last_synced_direct_access_gen = belt.direct_access_gen();
            return;
        }

        // Path 2: Already synced for this execution → skip (idempotent guard).
        if belt.run_gen() == self.last_synced_run_gen {
            return;
        }

        // Paths 3 and 4 both recompute is_stalled (cheap: two field reads).
        self.is_stalled = belt.empty_space_front() == 0 && !belt.is_empty();

        let front_consumed = belt.last_run_front_consumed();
        let back_added = belt.last_run_back_added();

        // Path 3: Only advancement (no items entered or left) → skip rescan.
        // Interpolation formula (base - elapsed * speed) already handles pure movement.
        if front_consumed == 0 && back_added == 0 {
            self.last_synced_run_gen = belt.run_gen();
            return;
        }

        // Path 4: Incremental sync — O(k) for k items changed.
        self.incremental_sync(belt, tick, front_consumed, back_added);
        self.last_synced_run_gen = belt.run_gen();
    }

    /// Full O(n) rescan of belt state. Resets start_idx and rebuilds SoA arrays.
    fn full_sync(&mut self, belt: &Belt, tick: Ticks) {
        self.sync_tick = tick;
        self.speed = belt.speed();
        self.length = belt.length();
        self.is_stalled = belt.empty_space_front() == 0 && !belt.is_empty();
        self.start_idx = 0;

        self.base_distances.clear();
        self.item_types.clear();
        self.item_counts.clear();

        for pos in belt.item_positions() {
            for m in 0..pos.multiplicity {
                let distance = pos.distance_from_front as u32 + m * ITEM_SIZE as u32;
                debug_assert!(
                    distance < self.length as u32,
                    "Belt item position {} exceeds belt length {} (distance_from_front={}, m={}, multiplicity={})",
                    distance,
                    self.length,
                    pos.distance_from_front,
                    m,
                    pos.multiplicity
                );
                self.base_distances.push(distance);
                self.item_types.push(pos.item_type);
                self.item_counts.push(pos.item_count);
            }
        }
    }

    /// Incremental O(k) sync: advance start_idx for front removals, append adjusted
    /// base distances for back additions.
    fn incremental_sync(&mut self, belt: &Belt, tick: Ticks, front_consumed: u16, back_added: u16) {
        // Check if adjusted base distances could overflow u32. The maximum
        // adjusted_base is `actual_distance + elapsed_offset` where actual_distance
        // < belt.length(). If the sum can't fit in u32, fall back to full sync.
        let elapsed_ticks = tick.saturating_sub(self.sync_tick);
        let elapsed_offset_u64 = elapsed_ticks as u64 * self.speed as u64;
        if elapsed_offset_u64 + belt.length() as u64 > u32::MAX as u64 {
            self.full_sync(belt, tick);
            self.last_synced_direct_access_gen = belt.direct_access_gen();
            return;
        }
        let elapsed_offset = elapsed_offset_u64 as u32;

        // Front removal: advance start_idx by expanded items consumed.
        self.start_idx += front_consumed as usize;
        debug_assert!(
            self.start_idx <= self.base_distances.len(),
            "start_idx {} exceeded array len {} after consuming {} front items",
            self.start_idx,
            self.base_distances.len(),
            front_consumed,
        );

        // Back addition: resize arrays once, fill from end backward using
        // zero-alloc reverse visitor (back-to-front order matches fill direction).
        if back_added > 0 {
            let back_end = belt.length() as u32 - belt.empty_space_back() as u32;
            let old_len = self.base_distances.len();
            let new_len = old_len + back_added as usize;

            self.base_distances.resize(new_len, 0);
            self.item_types.resize(new_len, 0);
            self.item_counts.resize(new_len, 0);

            let base_distances = &mut self.base_distances;
            let item_types = &mut self.item_types;
            let item_counts = &mut self.item_counts;
            let mut write_idx = new_len;

            belt.visit_back_expanded_items_rev(back_added as u32, |item_type, item_count| {
                write_idx -= 1;
                let items_from_back = (new_len - write_idx) as u32;
                let actual_distance = back_end - items_from_back * ITEM_SIZE as u32;
                base_distances[write_idx] = actual_distance + elapsed_offset;
                item_types[write_idx] = item_type;
                item_counts[write_idx] = item_count;
            });
        }

        // Compact when dead prefix exceeds half the total array length.
        if self.start_idx > self.base_distances.len() / 2 {
            self.compact();
        }
    }

    /// Drains the dead prefix (items before start_idx) from SoA arrays.
    fn compact(&mut self) {
        if self.start_idx > 0 {
            self.base_distances.drain(..self.start_idx);
            self.item_types.drain(..self.start_idx);
            self.item_counts.drain(..self.start_idx);
            self.start_idx = 0;
        }
    }

    /// Returns the belt ID.
    pub fn belt_id(&self) -> BeltId {
        self.belt_id
    }

    /// Returns the sync tick (when base positions were captured).
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    /// Returns the belt speed (distance per tick).
    pub fn speed(&self) -> BeltSpeed {
        self.speed
    }

    /// Returns the belt length.
    pub fn length(&self) -> BeltDistance {
        self.length
    }

    /// Returns whether the belt is stalled (items at front, can't move forward).
    ///
    /// Useful for renderers to display stall indicators. Interpolation still
    /// runs with clamping even when stalled, so trailing items may move forward.
    pub fn is_stalled(&self) -> bool {
        self.is_stalled
    }

    /// Returns whether the cache is empty (no items).
    pub fn is_empty(&self) -> bool {
        self.start_idx >= self.base_distances.len()
    }

    /// Returns the number of stacks on this belt.
    pub fn num_stacks(&self) -> usize {
        self.base_distances.len() - self.start_idx
    }

    /// Computes interpolated distances at `render` into the caller-provided `scratch`
    /// buffer and returns a slice borrow over the written region.
    ///
    /// Takes `&self` — the renderer owns the scratch buffer (reuse across belts is
    /// encouraged). `scratch` is cleared and repopulated on each call.
    /// The returned slice is contiguous for SIMD-friendly processing.
    /// Supports fractional ticks for smooth sub-tick interpolation.
    pub fn distances_into<'a>(&self, render: RenderTick, scratch: &'a mut Vec<u32>) -> &'a [u32] {
        let active = &self.base_distances[self.start_idx..];
        scratch.clear();
        scratch.reserve(active.len());

        let elapsed = render.elapsed_from(self.sync_tick);
        let offset = (elapsed * self.speed as f32) as u32;

        for (i, &base) in active.iter().enumerate() {
            let moved = base.saturating_sub(offset);
            let clamped = if i == 0 {
                moved
            } else {
                moved.max(scratch[i - 1] + ITEM_SIZE as u32)
            };
            scratch.push(clamped);
        }

        scratch.as_slice()
    }

    /// Returns the item types slice (offset by start_idx).
    pub fn item_types(&self) -> &[ItemType] {
        &self.item_types[self.start_idx..]
    }

    /// Returns the item counts slice (offset by start_idx).
    pub fn item_counts(&self) -> &[u16] {
        &self.item_counts[self.start_idx..]
    }

    /// Returns the base distances slice (offset by start_idx).
    pub fn base_distances(&self) -> &[u32] {
        &self.base_distances[self.start_idx..]
    }
}

/// Displays the belt's state at its sync tick as ASCII art.
///
/// The format is: `F<[ _ _ _ _ _ _ _ _ ]` where:
/// - `F<` indicates the front (output) direction
/// - `_` represents an empty slot
/// - Item types are shown using characters from [`Belt::item_type_char`]
///
/// Shows positions at [`BeltCacheEntry::sync_tick`] (no interpolation). For
/// interpolation at a specific render tick, use [`BeltCacheEntry::display_at`].
///
/// # Examples
///
/// ```ignore
/// let mut entry = BeltCacheEntry::new(belt_id);
/// entry.sync(&belt, 100);
/// println!("{}", entry);
/// // Output: "F<[ * _ + _ _ _ _ _ ]"
/// ```
impl fmt::Display for BeltCacheEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_belt_ascii(f, self, self.base_distances())
    }
}

/// Wrapper returned by [`BeltCacheEntry::display_at`] that renders the belt's
/// ASCII art at a specific [`RenderTick`] (with interpolation).
///
/// **Debug / test convenience.** The `Display` impl allocates a fresh `Vec`
/// per format call; production rendering should use
/// [`BeltCacheEntry::distances_into`] with a reusable scratch buffer.
pub struct DisplayAt<'a> {
    entry: &'a BeltCacheEntry,
    render: RenderTick,
}

impl fmt::Display for DisplayAt<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut scratch = Vec::new();
        let distances = self.entry.distances_into(self.render, &mut scratch);
        fmt_belt_ascii(f, self.entry, distances)
    }
}

impl BeltCacheEntry {
    /// Returns a value whose [`Display`](fmt::Display) impl renders the belt
    /// ASCII at the given render tick (with interpolation).
    pub fn display_at(&self, render: RenderTick) -> DisplayAt<'_> {
        DisplayAt {
            entry: self,
            render,
        }
    }
}

fn fmt_belt_ascii(
    f: &mut fmt::Formatter<'_>,
    entry: &BeltCacheEntry,
    distances: &[u32],
) -> fmt::Result {
    let num_slots = (entry.length as u32 / ITEM_SIZE as u32) as usize;
    let mut slots: Vec<char> = vec!['_'; num_slots];

    let types = entry.item_types();
    for (i, &distance) in distances.iter().enumerate() {
        let slot_idx = (distance / ITEM_SIZE as u32) as usize;
        if slot_idx < num_slots {
            let char_for_item = Belt::item_type_char(types[i]);
            slots[slot_idx] = char_for_item;
        }
    }

    write!(f, "F<[")?;
    for c in &slots {
        write!(f, " {}", c)?;
    }
    write!(f, " ]")
}

impl Default for BeltCacheEntry {
    fn default() -> Self {
        Self {
            belt_id: BeltId::new(0),
            sync_tick: 0,
            speed: 0,
            length: 0,
            is_stalled: false,
            base_distances: Vec::new(),
            item_types: Vec::new(),
            item_counts: Vec::new(),
            start_idx: 0,
            last_synced_run_gen: u64::MAX,
            last_synced_direct_access_gen: u64::MAX,
        }
    }
}

/// Manages belt position caches for all belts in a segment.
///
/// Provides efficient per-frame position queries with lazy sync on wake events.
#[derive(Debug, Clone, Default)]
pub struct LocalBeltCache {
    /// Cached state per belt ID.
    belts: HashMap<BeltId, BeltCacheEntry>,
}

impl LocalBeltCache {
    /// Creates a new empty cache.
    pub fn new() -> Self {
        Self {
            belts: HashMap::new(),
        }
    }

    /// Returns the number of cached belts.
    pub fn len(&self) -> usize {
        self.belts.len()
    }

    /// Returns whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.belts.is_empty()
    }

    /// Syncs a single belt to the cache.
    ///
    /// Call this when a belt has executed to update its cached positions.
    pub fn sync(&mut self, belt_id: BeltId, belt: &Belt, tick: Ticks) {
        let entry = self
            .belts
            .entry(belt_id)
            .or_insert_with(|| BeltCacheEntry::new(belt_id));
        entry.sync(belt, tick);
    }

    /// Syncs multiple belts that were executed this tick.
    ///
    /// Call this after `segment.run()` with the executed belt IDs.
    ///
    /// # Arguments
    /// * `belt_ids` - Belt IDs that were executed this tick
    /// * `belts` - Reference to segment's belt storage
    /// * `tick` - Current simulation tick
    pub fn sync_executed(&mut self, belt_ids: &[BeltId], belts: &[Belt], tick: Ticks) {
        for &belt_id in belt_ids {
            if let Some(belt) = belts.get(belt_id.idx()) {
                self.sync(belt_id, belt, tick);
            }
        }
    }

    /// Syncs belts that were executed this tick, reading from a segment's bitmap.
    ///
    /// Iterates the segment's `executed_belts_bitmap()` to find executed belt indices
    /// and syncs each belt's cache entry.
    pub fn sync_executed_bitmap(
        &mut self,
        segment: &factory_core::world::segment::Segment,
        tick: Ticks,
    ) {
        let belts = segment.belts();
        for idx in segment.executed_belts_bitmap().iter_set_bits() {
            let belt_id = BeltId::new(idx as u16);
            if let Some(belt) = belts.get(idx) {
                self.sync(belt_id, belt, tick);
            }
        }
    }

    /// Syncs belts that are both executed AND present in the `observed` slice.
    ///
    /// `observed` must be sorted; binary-searched for each executed belt id. Use
    /// this when the caller wants to bound cache growth to belts the renderer
    /// is actually watching — the unconditional [`Self::sync_executed_bitmap`] caches
    /// every executed belt regardless of whether anything will read it.
    pub fn sync_executed_bitmap_observed(
        &mut self,
        segment: &factory_core::world::segment::Segment,
        tick: Ticks,
        observed: &[BeltId],
    ) {
        if observed.is_empty() {
            return;
        }
        let belts = segment.belts();
        for idx in segment.executed_belts_bitmap().iter_set_bits() {
            let belt_id = BeltId::new(idx as u16);
            if observed.binary_search(&belt_id).is_err() {
                continue;
            }
            if let Some(belt) = belts.get(idx) {
                self.sync(belt_id, belt, tick);
            }
        }
    }

    /// Get cached entry for a belt (immutable).
    pub fn get(&self, belt_id: BeltId) -> Option<&BeltCacheEntry> {
        self.belts.get(&belt_id)
    }

    /// Get cached entry for a belt (mutable). Prefer [`Self::get`] for read-only
    /// access — [`BeltCacheEntry::distances_into`] is `&self`-clean.
    pub fn get_mut(&mut self, belt_id: BeltId) -> Option<&mut BeltCacheEntry> {
        self.belts.get_mut(&belt_id)
    }

    /// Removes a belt from the cache.
    ///
    /// Call this when a belt is removed from the segment.
    pub fn remove(&mut self, belt_id: BeltId) {
        self.belts.remove(&belt_id);
    }

    /// Clears all cached belts.
    pub fn clear(&mut self) {
        self.belts.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::SlotLimitConfig;
    use factory_core::logistics::buffer::BufferFilter;
    use factory_types::{ITEM_SIZE, SlotLimitConfigId};

    /// Test helper: owned `Vec` wrapper around the scratch-taking `distances_into`.
    fn distances(entry: &BeltCacheEntry, render: RenderTick) -> Vec<u32> {
        let mut scratch = Vec::new();
        entry.distances_into(render, &mut scratch);
        scratch
    }

    fn make_test_belt() -> Belt {
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed); // length=1280, speed=128
        belt.add_item(factory_core::logistics::Stack::new(1, 5));
        belt
    }

    #[test]
    fn sync_captures_positions() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");
        assert_eq!(entry.sync_tick(), 100);
        assert_eq!(entry.speed(), ITEM_SIZE as BeltSpeed);
        assert!(!entry.is_empty());
        assert_eq!(entry.num_stacks(), 1);
    }

    #[test]
    fn distances_applies_offset() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Get base distance at sync tick
        let base_distance = entry.base_distances()[0];

        // At sync tick, distances should match base
        let distances_at_sync = distances(entry, RenderTick::at_tick(100));
        assert_eq!(distances_at_sync[0], base_distance);

        // After 5 ticks, items should have moved by 5 * speed
        let distances_at_105 = distances(entry, RenderTick::at_tick(105));
        let expected_offset = 5 * ITEM_SIZE as u32;
        assert_eq!(
            distances_at_105[0],
            base_distance.saturating_sub(expected_offset)
        );
    }

    #[test]
    fn distances_supports_fractional_ticks() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");
        let base_distance = entry.base_distances()[0];

        // At tick 105.5, items should have moved by 5.5 * speed
        let distances = distances(entry, RenderTick::new(105, 0.5));
        let expected_offset = (5.5 * ITEM_SIZE as f32) as u32;
        assert_eq!(distances[0], base_distance.saturating_sub(expected_offset));
    }

    #[test]
    fn soa_arrays_are_consistent() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");

        // All SoA arrays should have the same length
        let len = entry.num_stacks();
        assert_eq!(entry.base_distances().len(), len);
        assert_eq!(entry.item_types().len(), len);
        assert_eq!(entry.item_counts().len(), len);

        // Check values
        assert_eq!(entry.item_types()[0], 1);
        assert_eq!(entry.item_counts()[0], 5);
    }

    #[test]
    fn sync_executed_updates_multiple_belts() {
        let belt1 = make_test_belt();
        let belt2 = make_test_belt();
        let belts = vec![belt1, belt2];
        let executed = vec![BeltId::new(0), BeltId::new(1)];

        let mut cache = LocalBeltCache::new();
        cache.sync_executed(&executed, &belts, 50);

        assert_eq!(cache.len(), 2);
        assert!(cache.get(BeltId::new(0)).is_some());
        assert!(cache.get(BeltId::new(1)).is_some());
    }

    #[test]
    fn distances_deterministic_and_tick_sensitive() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");

        // Same tick → identical result.
        let render = RenderTick::at_tick(101);
        let distances1 = distances(entry, render);
        let distances2 = distances(entry, render);
        assert_eq!(distances1, distances2);

        // Different tick → different positions (item still has space to move).
        let distances3 = distances(entry, RenderTick::at_tick(102));
        assert_ne!(distances1, distances3);

        // Different sub-tick fraction → different positions.
        let distances4 = distances(entry, RenderTick::new(102, 0.5));
        assert_ne!(distances3, distances4);
    }

    #[test]
    fn multiplicity_expands_to_individual_items() {
        use factory_core::logistics::MultiStack;

        // Create a belt with an item that has multiplicity > 1
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5, // 5 slots
            ITEM_SIZE as BeltSpeed,
            0,                             // empty_space_front = 0 (item at front)
            ITEM_SIZE as BeltDistance * 2, // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(1, 1, 3), None)], // multiplicity = 3
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");

        // Should have 3 individual entries, not 1 entry with multiplicity
        assert_eq!(entry.num_stacks(), 3);

        // Each entry should have the same item type
        assert_eq!(entry.item_types(), &[1, 1, 1]);

        // Distances should be spaced by ITEM_SIZE
        let distances = entry.base_distances();
        assert_eq!(distances[0], 0);
        assert_eq!(distances[1], ITEM_SIZE as u32);
        assert_eq!(distances[2], ITEM_SIZE as u32 * 2);
    }

    #[test]
    fn display_matches_belt_display() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");

        let local_display = entry.to_string();
        let belt_display = belt.to_string();
        assert_eq!(local_display, belt_display);
    }

    #[test]
    fn display_with_multiplicity() {
        use factory_core::logistics::MultiStack;

        // Create a belt with multiplicity=3 item at front
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5, // 5 slots
            ITEM_SIZE as BeltSpeed,
            0,                             // empty_space_front = 0 (item at front)
            ITEM_SIZE as BeltDistance * 2, // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(0, 1, 3), None)], // type 0, multiplicity = 3
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");

        // Display reflects base positions at sync tick.
        assert_eq!(entry.to_string(), "F<[ * * * _ _ ]");
        assert_eq!(entry.to_string(), belt.to_string());
    }

    #[test]
    fn stalled_packed_belt_maintains_positions() {
        use factory_core::logistics::MultiStack;

        // Create a belt with items at front (stalled state)
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5, // 5 slots
            ITEM_SIZE as BeltSpeed,
            0,                             // empty_space_front = 0 (item at front - stalled)
            ITEM_SIZE as BeltDistance * 3, // empty_space_back = 3 slots empty
            vec![
                (MultiStack::new(1, 1), Some(0)), // Item at front
                (MultiStack::new(1, 1), None),    // Item behind it
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Belt should be detected as stalled
        assert!(
            entry.is_stalled(),
            "belt with items at front should be stalled"
        );

        // Get base distances
        let base = entry.base_distances().to_vec();
        assert_eq!(base, vec![0, ITEM_SIZE as u32]);

        // Query at future tick - distances should NOT change (stalled)
        let future_distances = distances(entry, RenderTick::at_tick(200)).to_vec();
        assert_eq!(
            future_distances, base,
            "stalled belt should maintain positions"
        );

        // Query at fractional tick - still stable
        let frac_distances = distances(entry, RenderTick::new(150, 0.5)).to_vec();
        assert_eq!(
            frac_distances, base,
            "stalled belt should maintain positions at fractional ticks"
        );
    }

    #[test]
    fn non_stalled_belt_interpolates_normally() {
        // Create a belt with items NOT at front (not stalled)
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));
        // Item is at back, not front - belt is not stalled

        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Belt should NOT be stalled (item not at front)
        assert!(
            !entry.is_stalled(),
            "belt with items not at front should not be stalled"
        );

        // Get base distance
        let base = entry.base_distances()[0];

        // Query at future tick - distance should decrease (normal interpolation)
        let future_distances = distances(entry, RenderTick::at_tick(105));
        let expected = base.saturating_sub(5 * ITEM_SIZE as u32);
        assert_eq!(
            future_distances[0], expected,
            "non-stalled belt should interpolate"
        );
    }

    /// A fully packed belt (simulating a full dangling belt from storage) reports
    /// stalled state and freezes interpolation at correct contiguous positions.
    #[test]
    fn stalled_full_belt_cache_positions() {
        use factory_core::logistics::MultiStack;

        // Simulate a fully packed dangling belt: 5 slots, all filled, item at front.
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5, // 5 slots
            ITEM_SIZE as BeltSpeed,
            0, // empty_space_front = 0 (item at front)
            0, // empty_space_back = 0 (completely full)
            vec![
                (MultiStack::with_multiplicity(1, 1, 5), None), // 5 items packed together
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Belt should be detected as stalled
        assert!(entry.is_stalled(), "fully packed belt should be stalled");

        // Should have 5 individual items expanded from multiplicity
        assert_eq!(entry.num_stacks(), 5);

        // Items should be at contiguous positions from front
        let base = entry.base_distances().to_vec();
        assert_eq!(
            base,
            vec![
                0,
                ITEM_SIZE as u32,
                ITEM_SIZE as u32 * 2,
                ITEM_SIZE as u32 * 3,
                ITEM_SIZE as u32 * 4
            ]
        );

        // At a future tick, distances should NOT change (stalled)
        let future = distances(entry, RenderTick::at_tick(200)).to_vec();
        assert_eq!(future, base, "stalled belt should not interpolate");

        // At fractional tick, distances should still NOT change
        let frac = distances(entry, RenderTick::new(150, 0.75)).to_vec();
        assert_eq!(
            frac, base,
            "stalled belt should not interpolate at fractional ticks"
        );
    }

    /// A belt with items mid-transit (simulating a belt still filling from storage)
    /// correctly interpolates positions toward the front.
    #[test]
    fn partially_filled_belt_cache_interpolation() {
        use factory_core::logistics::MultiStack;

        // Belt with 8 slots, 2 items near the back (traveling toward front).
        // Item at distance 6*ITEM_SIZE from front (slot 6), empty_space_front = 6*ITEM_SIZE.
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 8, // 8 slots
            ITEM_SIZE as BeltSpeed,
            ITEM_SIZE as BeltDistance * 6, // empty_space_front = 6 slots gap
            0,                             // empty_space_back = 0
            vec![
                (MultiStack::with_multiplicity(1, 1, 2), None), // 2 items packed at back
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Belt should NOT be stalled (items not at front)
        assert!(
            !entry.is_stalled(),
            "belt with items not at front should not be stalled"
        );

        // Base distances: items at slot 6 and slot 7
        let base = entry.base_distances().to_vec();
        assert_eq!(base, vec![ITEM_SIZE as u32 * 6, ITEM_SIZE as u32 * 7]);

        // After 3 ticks at speed=ITEM_SIZE, items should have moved 3 slots closer
        let after_3 = distances(entry, RenderTick::at_tick(103)).to_vec();
        assert_eq!(after_3, vec![ITEM_SIZE as u32 * 3, ITEM_SIZE as u32 * 4]);

        // At tick 100.5 (fractional), items should be at 5.5 slots from front
        let frac = distances(entry, RenderTick::new(100, 0.5)).to_vec();
        let expected_offset = (0.5 * ITEM_SIZE as f32) as u32;
        assert_eq!(
            frac,
            vec![
                ITEM_SIZE as u32 * 6 - expected_offset,
                ITEM_SIZE as u32 * 7 - expected_offset
            ]
        );
    }

    // =========================================================================
    // Compression Interpolation Tests
    // =========================================================================

    /// Head group at front + trailing items with a gap: trailing items smoothly
    /// interpolate toward the head group via clamping.
    #[test]
    fn compression_interpolation_trailing_items_move() {
        use factory_core::logistics::MultiStack;

        // 8-slot belt: head group at [0, IS], gap of 3*IS, trailing group at [5*IS, 6*IS]
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 8,
            ITEM_SIZE as BeltSpeed,
            0,                         // items at front (stalled)
            ITEM_SIZE as BeltDistance, // 1 slot empty at back
            vec![
                (MultiStack::new(1, 1), Some(0)), // at 0, gap 0 to next
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance * 3)), // at IS, gap 3*IS
                (MultiStack::new(1, 1), Some(0)), // at 5*IS, gap 0
                (MultiStack::new(1, 1), None),    // at 6*IS
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");
        assert!(entry.is_stalled());

        // Base: [0, 128, 640, 768]
        let base = entry.base_distances().to_vec();
        assert_eq!(
            base,
            vec![
                0,
                ITEM_SIZE as u32,
                ITEM_SIZE as u32 * 5,
                ITEM_SIZE as u32 * 6
            ]
        );

        // After 2 ticks (offset = 256):
        //   Item 0: sat_sub(0, 256) = 0
        //   Item 1: max(sat_sub(128, 256)=0, 0+128) = 128
        //   Item 2: max(sat_sub(640, 256)=384, 128+128=256) = 384
        //   Item 3: max(sat_sub(768, 256)=512, 384+128=512) = 512
        let d = distances(entry, RenderTick::at_tick(102)).to_vec();
        assert_eq!(
            d,
            vec![
                0,
                ITEM_SIZE as u32,
                ITEM_SIZE as u32 * 3,
                ITEM_SIZE as u32 * 4
            ]
        );

        // Head group [0, IS] stayed put; trailing group moved from [5*IS, 6*IS] to [3*IS, 4*IS]
    }

    /// Three single-item groups separated by gaps all compress to the front.
    #[test]
    fn compression_multiple_groups_with_gaps() {
        use factory_core::logistics::MultiStack;

        // 10-slot belt: item at [0], gap 2*IS, item at [3*IS], gap 3*IS, item at [7*IS]
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 10,
            ITEM_SIZE as BeltSpeed,
            0,
            ITEM_SIZE as BeltDistance * 2, // 2 slots empty at back
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance * 2)), // at 0, gap 2*IS
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance * 3)), // at 3*IS, gap 3*IS
                (MultiStack::new(1, 1), None),                                // at 7*IS
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");

        let base = entry.base_distances().to_vec();
        assert_eq!(base, vec![0, ITEM_SIZE as u32 * 3, ITEM_SIZE as u32 * 7]);

        // After 5 ticks (offset = 5*IS = 640):
        //   Item 0: sat_sub(0, 640) = 0
        //   Item 1: max(sat_sub(384, 640)=0, 0+128) = 128
        //   Item 2: max(sat_sub(896, 640)=256, 128+128=256) = 256
        let d = distances(entry, RenderTick::at_tick(105)).to_vec();
        assert_eq!(d, vec![0, ITEM_SIZE as u32, ITEM_SIZE as u32 * 2]);
    }

    /// After enough elapsed time, scattered items fully compress to packed positions.
    #[test]
    fn full_compression_packs_at_front() {
        use factory_core::logistics::MultiStack;

        // 10-slot belt with 4 items at every-other slot: [0, 2*IS, 4*IS, 6*IS]
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 10,
            ITEM_SIZE as BeltSpeed,
            0,
            ITEM_SIZE as BeltDistance * 3,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // at 0, gap IS
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // at 2*IS, gap IS
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // at 4*IS, gap IS
                (MultiStack::new(1, 1), None),                            // at 6*IS
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");

        // After 100 ticks (offset far exceeds all base distances):
        // All sat_sub to 0, then clamp to packed [0, IS, 2*IS, 3*IS]
        let d = distances(entry, RenderTick::at_tick(200)).to_vec();
        assert_eq!(
            d,
            vec![
                0,
                ITEM_SIZE as u32,
                ITEM_SIZE as u32 * 2,
                ITEM_SIZE as u32 * 3
            ]
        );
    }

    /// Sub-tick interpolation works correctly during compression.
    #[test]
    fn compression_fractional_tick() {
        use factory_core::logistics::MultiStack;

        // Belt with item at front and trailing item at 4*IS
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 8,
            ITEM_SIZE as BeltSpeed,
            0,
            ITEM_SIZE as BeltDistance * 3,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance * 3)), // at 0, gap 3*IS
                (MultiStack::new(1, 1), None),                                // at 4*IS
            ],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");

        // At tick 101.5 (offset = 1.5 * 128 = 192):
        //   Item 0: sat_sub(0, 192) = 0
        //   Item 1: max(sat_sub(512, 192)=320, 0+128) = 320
        let d = distances(entry, RenderTick::new(101, 0.5)).to_vec();
        assert_eq!(d[0], 0);
        assert_eq!(d[1], ITEM_SIZE as u32 * 4 - 192); // 512 - 192 = 320
    }

    /// Regression: fully packed belt at front stays packed (same as before the fix).
    #[test]
    fn already_packed_belt_stays_packed() {
        use factory_core::logistics::MultiStack;

        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![(MultiStack::with_multiplicity(1, 1, 5), None)],
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");
        assert!(entry.is_stalled());

        let expected = vec![
            0,
            ITEM_SIZE as u32,
            ITEM_SIZE as u32 * 2,
            ITEM_SIZE as u32 * 3,
            ITEM_SIZE as u32 * 4,
        ];

        let d = distances(entry, RenderTick::at_tick(200)).to_vec();
        assert_eq!(d, expected);

        let d = distances(entry, RenderTick::new(150, 0.75)).to_vec();
        assert_eq!(d, expected);
    }

    /// Regression: a normal flowing belt (no items at front) behaves identically.
    #[test]
    fn normal_flowing_belt_unchanged() {
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));

        let belt_id = BeltId::new(0);
        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("cached");
        assert!(!entry.is_stalled());

        let base = entry.base_distances()[0];

        // After 3 ticks: simple subtraction, no clamping needed
        let d = distances(entry, RenderTick::at_tick(103));
        assert_eq!(d[0], base.saturating_sub(3 * ITEM_SIZE as u32));
    }

    /// Test that an invalid belt state where multiplicity expansion would exceed
    /// belt length is caught. When the `sanity-check` feature is enabled, the panic
    /// occurs at construction (inside `with_state`); otherwise at `cache.sync`.
    ///
    /// In production, belt logic should never create such invalid states.
    #[test]
    #[should_panic]
    #[cfg(debug_assertions)]
    fn sync_panics_on_invalid_multiplicity() {
        use factory_core::logistics::MultiStack;

        // Create an INVALID belt state where multiplicity would expand beyond belt length.
        // Belt: 5 slots (640 length), empty_space_front=256 (2 slots)
        // Item at distance 256 with multiplicity 4 would span [256, 768) - exceeds belt!
        let belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5, // 5 slots = 640
            ITEM_SIZE as BeltSpeed,
            ITEM_SIZE as BeltDistance * 2, // empty_space_front = 256 (item starts at slot 2)
            0,                             // empty_space_back = 0 (invalid: should be -128!)
            vec![(MultiStack::with_multiplicity(1, 1, 4), None)], // multiplicity = 4
        );
        let belt_id = BeltId::new(0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);
    }

    // =========================================================================
    // Four-Path Sync Tests
    // =========================================================================

    /// First sync always takes the full rescan path (sentinel gen values).
    #[test]
    fn first_sync_always_full() {
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));
        // Belt has direct_access_gen=1, run_gen=0
        // Cache has sentinel gens (u64::MAX) → path 1 triggers

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);

        assert_eq!(entry.num_stacks(), 1);
        assert_eq!(entry.sync_tick(), 100);
    }

    /// Calling sync twice with the same belt state (same run_gen) is a no-op (path 2).
    #[test]
    fn sync_idempotent() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::testing::BeltEndpoints;

        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));

        let mut entry = BeltCacheEntry::new(BeltId::new(0));

        // First sync: full rescan (path 1 via sentinel)
        entry.sync(&belt, 100);
        let stacks_after_first = entry.num_stacks();

        // Run the belt once to get a new run_gen
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        entry.sync(&belt, 101);
        let base_after_exec = entry.base_distances().to_vec();

        // Second sync with same belt state (no new execution) → path 2 skip
        entry.sync(&belt, 102);
        assert_eq!(entry.num_stacks(), stacks_after_first);
        // base_distances should not change (no resync happened)
        assert_eq!(entry.base_distances(), base_after_exec.as_slice());
    }

    /// When deltas are (0, empty), sync skips rescan but recomputes is_stalled (path 3).
    #[test]
    fn sync_skips_on_advance_only() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::testing::BeltEndpoints;

        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));

        let mut entry = BeltCacheEntry::new(BeltId::new(0));

        // Initial full sync
        entry.sync(&belt, 100);
        let base_before = entry.base_distances().to_vec();
        let sync_tick_before = entry.sync_tick();

        // Run with disconnected endpoints (advance only, no IO)
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        assert_eq!(belt.last_run_front_consumed(), 0);
        assert_eq!(belt.last_run_back_added(), 0);

        // Sync again → path 3 (advance only), base_distances unchanged
        entry.sync(&belt, 101);
        assert_eq!(entry.base_distances(), base_before.as_slice());
        // sync_tick should NOT be updated (path 3 skips rescan)
        assert_eq!(entry.sync_tick(), sync_tick_before);
    }

    /// is_stalled is recomputed even on the skip path (path 3).
    #[test]
    fn stalled_flag_updates_on_skip_path() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::testing::BeltEndpoints;

        // Belt with a single item NOT at front (not stalled)
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));
        // Item is at the back, empty_space_front > 0

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);
        assert!(!entry.is_stalled());

        // Advance belt until item reaches front (4 ticks at speed=ITEM_SIZE on a 5-slot belt)
        for tick in 1..=5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
            entry.sync(&belt, 100 + tick);
        }
        // Item should now be at front → stalled
        assert!(entry.is_stalled());
    }

    /// Incremental sync correctly removes front items via start_idx (path 4).
    #[test]
    fn incremental_sync_removes_front() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::MultiStack;
        use factory_core::logistics::testing::{BeltEndpoints, InputItemBuffer, SinkEndpoint};

        // Belt with 3 items at front, connected to an output
        let mut belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 10,
            ITEM_SIZE as BeltSpeed,
            0, // items at front
            ITEM_SIZE as BeltDistance * 7,
            vec![(MultiStack::with_multiplicity(1, 1, 3), None)],
        );

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);
        assert_eq!(entry.num_stacks(), 3);

        // Run with an output sink to drain items from front
        let slot_limit = SlotLimitConfig::unlimited();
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

        let consumed = belt.last_run_front_consumed();
        assert!(consumed > 0, "should have consumed items from front");

        entry.sync(&belt, 101);
        // num_stacks should decrease by items consumed
        assert_eq!(entry.num_stacks(), 3 - consumed as usize);
    }

    /// Incremental sync correctly adds back items with adjusted base distances (path 4).
    #[test]
    fn incremental_sync_adds_back() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::MultiStack;
        use factory_core::logistics::buffer::BeltSource;
        use factory_core::logistics::testing::{BeltEndpoints, OutputItemBuffer, SinkEndpoint};

        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        // First sync: empty belt
        entry.sync(&belt, 100);
        assert_eq!(entry.num_stacks(), 0);

        // Run with disconnected to establish run_gen in cache
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        entry.sync(&belt, 101);

        // Now feed items via an input source
        let slot_limit = SlotLimitConfig::unlimited();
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

        assert!(belt.last_run_back_added() > 0);

        entry.sync(&belt, 102);
        // Should now have items from the back stacks
        assert!(entry.num_stacks() > 0);
        assert_eq!(entry.item_types()[0], 42);
    }

    /// Incremental sync produces correct interpolated positions across multiple syncs.
    #[test]
    fn incremental_sync_interpolation_correct() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::MultiStack;
        use factory_core::logistics::buffer::BeltSource;
        use factory_core::logistics::testing::{BeltEndpoints, OutputItemBuffer, SinkEndpoint};

        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);

        let mut entry = BeltCacheEntry::new(BeltId::new(0));

        // First full sync at tick 100
        entry.sync(&belt, 100);

        // Run once to seed run_gen
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        entry.sync(&belt, 101);

        // Feed items and run
        let slot_limit = SlotLimitConfig::unlimited();
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        assert!(input.accept_multistack(&MultiStack::new(1, 3), &slot_limit));

        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );
        entry.sync(&belt, 102);

        let n = entry.num_stacks();
        assert!(n > 0);

        // Get interpolated distances at the current tick
        // At the sync_tick, distances should match base_distances
        let base = entry.base_distances().to_vec();
        let d = distances(&entry, RenderTick::at_tick(entry.sync_tick()));
        assert_eq!(d, base, "at sync tick, distances should match base");

        // Verify positions are plausible: all within belt length, monotonically increasing
        for i in 1..n {
            assert!(base[i] > base[i - 1], "base distances should increase");
        }
    }

    /// Full sync triggers when direct_access_gen changes (path 1).
    #[test]
    fn full_sync_on_direct_access() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::testing::BeltEndpoints;

        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);

        // Run belt once (establishes run_gen in cache)
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        entry.sync(&belt, 101);

        let stacks_before = entry.num_stacks();

        // Direct access: place another item (bumps direct_access_gen)
        belt.place_item_at_position(factory_core::logistics::Stack::new(2, 1), ITEM_SIZE * 5);

        // Run belt to get a new run_gen
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        entry.sync(&belt, 102);

        // Full rescan should see the new item
        assert!(
            entry.num_stacks() > stacks_before,
            "full sync should capture directly-added item"
        );
    }

    /// Full sync triggers on direct access even without an intervening execution.
    #[test]
    fn full_sync_on_direct_access_without_execution() {
        let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);
        assert_eq!(entry.num_stacks(), 1);

        // Direct access without running the belt
        belt.place_item_at_position(factory_core::logistics::Stack::new(2, 1), ITEM_SIZE * 5);

        // Sync again (no execution between) — path 1 triggers because
        // direct_access_gen changed even though run_gen is the same
        entry.sync(&belt, 101);
        assert_eq!(
            entry.num_stacks(),
            2,
            "should detect direct access and do full rescan"
        );
    }

    /// Compact resets start_idx after enough front removals.
    #[test]
    fn compact_resets_start_idx() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::MultiStack;
        use factory_core::logistics::testing::{BeltEndpoints, InputItemBuffer, SinkEndpoint};

        // Belt with many items at front
        let mut belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 10,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![(MultiStack::with_multiplicity(1, 1, 10), None)],
        );

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);
        assert_eq!(entry.num_stacks(), 10);

        // Drain items in batches — each run removes some from front
        let mut tick = 101;
        let slot_limit = SlotLimitConfig::unlimited();
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        while entry.num_stacks() > 2 {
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
            entry.sync(&belt, tick);
            tick += 1;
        }

        // After many front removals and compactions, cache should still
        // report correct remaining items
        let remaining = entry.num_stacks();
        assert!(remaining <= 2);
        // item_types, item_counts, base_distances should all be consistent
        assert_eq!(entry.item_types().len(), remaining);
        assert_eq!(entry.item_counts().len(), remaining);
        assert_eq!(entry.base_distances().len(), remaining);
    }

    /// Display impl works correctly with start_idx offset.
    #[test]
    fn display_correct_with_start_idx() {
        let config = factory_core::logistics::StackSizeConfig::default();

        use factory_core::logistics::MultiStack;
        use factory_core::logistics::testing::{BeltEndpoints, InputItemBuffer, SinkEndpoint};

        // Belt with items at front
        let mut belt = Belt::with_state(
            ITEM_SIZE as BeltDistance * 5,
            ITEM_SIZE as BeltSpeed,
            0,
            ITEM_SIZE as BeltDistance * 2,
            vec![(MultiStack::with_multiplicity(1, 1, 3), None)],
        );

        let mut entry = BeltCacheEntry::new(BeltId::new(0));
        entry.sync(&belt, 100);

        // Drain 1 item from front
        let slot_limit = SlotLimitConfig::unlimited();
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
        entry.sync(&belt, 101);

        // Display should not panic and should reflect remaining items.
        let display = entry.to_string();
        assert!(
            display.starts_with("F<["),
            "display should have correct format"
        );
    }
}
