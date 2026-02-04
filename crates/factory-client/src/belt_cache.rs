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
//! for SIMD-friendly batch subtraction. Computed distances are cached and only
//! recomputed when the render tick changes.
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
//! belt_cache.sync_woken(&entities.belts, &segment.belts, segment.current_tick());
//!
//! // Per-frame: get mutable state and query distances with fractional tick
//! let render = RenderTick::new(current_tick, frame_fraction);
//! if let Some(entry) = belt_cache.get_mut(belt_id) {
//!     let distances = entry.distances(render);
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
use factory_types::{BeltId, ITEM_SIZE, ItemType, Ticks};
use std::collections::HashMap;
use std::fmt;

use crate::RenderTick;

/// Per-belt cache of item positions for efficient rendering.
///
/// Uses Structure-of-Arrays (SoA) layout for SIMD-friendly distance computation.
/// Distances are cached and only recomputed when the render tick changes.
///
/// Items with multiplicity > 1 from the source `Belt` are expanded into separate
/// entries at adjacent positions (spaced by `ITEM_SIZE`), simplifying rendering code.
///
/// ## Stalled Belt Handling
///
/// When a belt has items stalled at the front (no output to drain them), interpolation
/// is disabled. Items maintain their synced positions regardless of elapsed time.
/// This prevents visual artifacts where items appear to "pile up" at distance 0.
#[derive(Debug, Clone)]
pub struct BeltCacheEntry {
    /// Belt ID for correlation.
    belt_id: BeltId,
    /// Tick when positions were last synced from authoritative Belt.
    sync_tick: Ticks,
    /// Belt speed (distance per tick) for interpolation.
    speed: u32,
    /// Belt length (for bounds checking).
    length: u32,
    /// Whether the belt is stalled (items at front, can't move forward).
    /// When true, interpolation is disabled and items stay at synced positions.
    is_stalled: bool,

    // SoA layout for base values (populated on sync)
    // Items with multiplicity > 1 are expanded into separate entries
    base_distances: Vec<u32>,
    item_types: Vec<ItemType>,
    item_counts: Vec<u16>,

    // Cached computed distances (populated lazily)
    cached_render: RenderTick,
    cached_distances: Vec<u32>,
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
            cached_render: RenderTick::default(),
            cached_distances: Vec::new(),
        }
    }

    /// Syncs from authoritative Belt state.
    ///
    /// Call this when the belt is woken (executed) to update base positions.
    /// Items with multiplicity > 1 are expanded into separate entries at adjacent
    /// positions (spaced by `ITEM_SIZE`).
    ///
    /// Automatically detects if the belt is stalled (items at front with no room
    /// to move forward). When stalled, interpolation is disabled to prevent
    /// items from visually piling up at distance 0.
    pub fn sync(&mut self, belt: &Belt, tick: Ticks) {
        self.sync_tick = tick;
        self.speed = belt.speed();
        self.length = belt.length();

        // Detect stalled state: items at front with no room to move
        // A belt is stalled when empty_space_front == 0 (item touching the front)
        // and the belt is not empty. In this case, items can't move forward.
        self.is_stalled = belt.empty_space_front() == 0 && !belt.is_empty();

        // Clear SoA arrays
        self.base_distances.clear();
        self.item_types.clear();
        self.item_counts.clear();

        // Populate from belt's current state, expanding multiplicity.
        for pos in belt.item_positions() {
            for m in 0..pos.multiplicity {
                let distance = pos.distance_from_front + m * ITEM_SIZE;
                debug_assert!(
                    distance < self.length,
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

        // Invalidate cached distances by setting to an impossible value
        self.cached_render = RenderTick::new(tick.wrapping_sub(1), 0.5);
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
    pub fn speed(&self) -> u32 {
        self.speed
    }

    /// Returns the belt length.
    pub fn length(&self) -> u32 {
        self.length
    }

    /// Returns whether the belt is stalled (items at front, can't move forward).
    ///
    /// When stalled, interpolation is disabled and items stay at their synced positions.
    pub fn is_stalled(&self) -> bool {
        self.is_stalled
    }

    /// Returns whether the cache is empty (no items).
    pub fn is_empty(&self) -> bool {
        self.base_distances.is_empty()
    }

    /// Returns the number of stacks on this belt.
    pub fn num_stacks(&self) -> usize {
        self.base_distances.len()
    }

    /// Returns computed distances at the given render tick.
    ///
    /// Lazily recomputes if the render tick has changed since the last call.
    /// The returned slice is contiguous for SIMD-friendly processing.
    /// Supports fractional ticks for smooth sub-tick interpolation.
    pub fn distances(&mut self, render: RenderTick) -> &[u32] {
        if render != self.cached_render {
            self.recompute_distances(render);
        }
        &self.cached_distances
    }

    /// Returns the item types slice.
    pub fn item_types(&self) -> &[ItemType] {
        &self.item_types
    }

    /// Returns the item counts slice.
    pub fn item_counts(&self) -> &[u16] {
        &self.item_counts
    }

    /// Returns the base distances slice (distances at sync_tick).
    pub fn base_distances(&self) -> &[u32] {
        &self.base_distances
    }

    /// Recomputes cached distances for the given render tick.
    fn recompute_distances(&mut self, render: RenderTick) {
        // Resize cached_distances to match base_distances
        self.cached_distances.clear();
        self.cached_distances.reserve(self.base_distances.len());

        if self.is_stalled {
            // Belt is stalled: items can't move forward, so skip interpolation.
            // Just copy base distances to prevent visual piling at distance 0.
            self.cached_distances
                .extend_from_slice(&self.base_distances);
        } else {
            // Normal interpolation: subtract elapsed distance from base positions
            let elapsed = render.elapsed_from(self.sync_tick);
            let offset = (elapsed * self.speed as f32) as u32;

            // SIMD-friendly loop: subtract offset from all base distances
            for &base in &self.base_distances {
                self.cached_distances.push(base.saturating_sub(offset));
            }
        }

        self.cached_render = render;
    }
}

/// Displays the belt's cached state as ASCII art.
///
/// The format is: `F<[ _ _ _ _ _ _ _ _ ]` where:
/// - `F<` indicates the front (output) direction
/// - `_` represents an empty slot
/// - Item types are shown using characters from [`Belt::item_type_char`]
///
/// Shows the state at the last cached tick. Call `distances(render)` first
/// if you need to display a specific tick.
///
/// # Examples
///
/// ```ignore
/// let mut entry = BeltCacheEntry::new(belt_id);
/// entry.sync(&belt, 100);
/// // Compute distances at tick 105
/// entry.distances(RenderTick::at_tick(105));
/// // Display the cached state
/// println!("{}", entry);
/// // Output: "F<[ * _ + _ _ _ _ _ ]"
/// ```
impl fmt::Display for BeltCacheEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let num_slots = (self.length / ITEM_SIZE) as usize;
        let mut slots: Vec<char> = vec!['_'; num_slots];

        // Fill in items at their cached positions
        for (i, &distance) in self.cached_distances.iter().enumerate() {
            let slot_idx = (distance / ITEM_SIZE) as usize;
            if slot_idx < num_slots {
                let char_for_item = Belt::item_type_char(self.item_types[i]);
                slots[slot_idx] = char_for_item;
            }
        }

        // Build the ASCII art string
        write!(f, "F<[")?;
        for c in &slots {
            write!(f, " {}", c)?;
        }
        write!(f, " ]")
    }
}

impl Default for BeltCacheEntry {
    fn default() -> Self {
        Self {
            belt_id: BeltId::new(0, 0),
            sync_tick: 0,
            speed: 0,
            length: 0,
            is_stalled: false,
            base_distances: Vec::new(),
            item_types: Vec::new(),
            item_counts: Vec::new(),
            cached_render: RenderTick::default(),
            cached_distances: Vec::new(),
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
    /// Call this when a belt is woken to update its cached positions.
    pub fn sync(&mut self, belt_id: BeltId, belt: &Belt, tick: Ticks) {
        let entry = self
            .belts
            .entry(belt_id)
            .or_insert_with(|| BeltCacheEntry::new(belt_id));
        entry.sync(belt, tick);
    }

    /// Syncs multiple belts that were woken this tick.
    ///
    /// Call this after `segment.run()` with the woken belt IDs.
    ///
    /// # Arguments
    /// * `woken_ids` - Belt IDs that were executed this tick
    /// * `belts` - Reference to segment's belt storage
    /// * `tick` - Current simulation tick
    pub fn sync_woken(&mut self, woken_ids: &[BeltId], belts: &[Belt], tick: Ticks) {
        for &belt_id in woken_ids {
            if let Some(belt) = belts.get(belt_id.idx()) {
                self.sync(belt_id, belt, tick);
            }
        }
    }

    /// Get cached entry for a belt (immutable).
    pub fn get(&self, belt_id: BeltId) -> Option<&BeltCacheEntry> {
        self.belts.get(&belt_id)
    }

    /// Get cached entry for a belt (mutable).
    ///
    /// Use this to call `distances(render)` which may recompute cached values.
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
    use factory_types::ITEM_SIZE;

    fn make_test_belt() -> Belt {
        let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE); // length=1280, speed=128
        belt.add_item(factory_core::logistics::Stack::new(1, 5));
        belt
    }

    #[test]
    fn sync_captures_positions() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get(belt_id).expect("belt should be cached");
        assert_eq!(entry.sync_tick(), 100);
        assert_eq!(entry.speed(), ITEM_SIZE);
        assert!(!entry.is_empty());
        assert_eq!(entry.num_stacks(), 1);
    }

    #[test]
    fn distances_applies_offset() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Get base distance at sync tick
        let base_distance = entry.base_distances()[0];

        // At sync tick, distances should match base
        let distances_at_sync = entry.distances(RenderTick::at_tick(100));
        assert_eq!(distances_at_sync[0], base_distance);

        // After 5 ticks, items should have moved by 5 * speed
        let distances_at_105 = entry.distances(RenderTick::at_tick(105));
        let expected_offset = 5 * ITEM_SIZE;
        assert_eq!(
            distances_at_105[0],
            base_distance.saturating_sub(expected_offset)
        );
    }

    #[test]
    fn distances_supports_fractional_ticks() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");
        let base_distance = entry.base_distances()[0];

        // At tick 105.5, items should have moved by 5.5 * speed
        let distances = entry.distances(RenderTick::new(105, 0.5));
        let expected_offset = (5.5 * ITEM_SIZE as f32) as u32;
        assert_eq!(distances[0], base_distance.saturating_sub(expected_offset));
    }

    #[test]
    fn soa_arrays_are_consistent() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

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
    fn sync_woken_updates_multiple_belts() {
        let belt1 = make_test_belt();
        let belt2 = make_test_belt();
        let belts = vec![belt1, belt2];
        let woken = vec![BeltId::new(0, 0), BeltId::new(1, 0)];

        let mut cache = LocalBeltCache::new();
        cache.sync_woken(&woken, &belts, 50);

        assert_eq!(cache.len(), 2);
        assert!(cache.get(BeltId::new(0, 0)).is_some());
        assert!(cache.get(BeltId::new(1, 0)).is_some());
    }

    #[test]
    fn distances_caches_computation() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // First call computes
        let render = RenderTick::at_tick(101);
        let _ = entry.distances(render);

        // Second call with same tick should return cached result
        let distances1 = entry.distances(render).to_vec();
        let distances2 = entry.distances(render).to_vec();
        assert_eq!(distances1, distances2);

        // Different tick should recompute (use tick 102, item still has space to move)
        let distances3 = entry.distances(RenderTick::at_tick(102)).to_vec();
        assert_ne!(distances1, distances3);

        // Different fraction should also recompute (use tick 102.5)
        let distances4 = entry.distances(RenderTick::new(102, 0.5)).to_vec();
        assert_ne!(distances3, distances4);
    }

    #[test]
    fn multiplicity_expands_to_individual_items() {
        use factory_core::logistics::MultiStack;

        // Create a belt with an item that has multiplicity > 1
        let belt = Belt::with_state(
            ITEM_SIZE * 5, // 5 slots
            ITEM_SIZE,
            0,             // empty_space_front = 0 (item at front)
            ITEM_SIZE * 2, // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(1, 1, 3), None, 1)], // multiplicity = 3
        );
        let belt_id = BeltId::new(0, 0);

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
        assert_eq!(distances[1], ITEM_SIZE);
        assert_eq!(distances[2], ITEM_SIZE * 2);
    }

    #[test]
    fn display_matches_belt_display() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Compute distances at sync tick, then display should match the belt's display
        entry.distances(RenderTick::at_tick(100));
        let local_display = entry.to_string();
        let belt_display = belt.to_string();
        assert_eq!(local_display, belt_display);
    }

    #[test]
    fn display_with_multiplicity() {
        use factory_core::logistics::MultiStack;

        // Create a belt with multiplicity=3 item at front
        let belt = Belt::with_state(
            ITEM_SIZE * 5, // 5 slots
            ITEM_SIZE,
            0,             // empty_space_front = 0 (item at front)
            ITEM_SIZE * 2, // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(0, 1, 3), None, 1)], // type 0, multiplicity = 3
        );
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let entry = cache.get_mut(belt_id).expect("belt should be cached");

        // Compute distances at sync tick
        entry.distances(RenderTick::at_tick(100));
        // Should display same as belt (first 3 slots filled with '*', last 2 empty)
        assert_eq!(entry.to_string(), "F<[ * * * _ _ ]");
        assert_eq!(entry.to_string(), belt.to_string());
    }

    #[test]
    fn stalled_belt_skips_interpolation() {
        use factory_core::logistics::MultiStack;

        // Create a belt with items at front (stalled state)
        let belt = Belt::with_state(
            ITEM_SIZE * 5, // 5 slots
            ITEM_SIZE,
            0,             // empty_space_front = 0 (item at front - stalled)
            ITEM_SIZE * 3, // empty_space_back = 3 slots empty
            vec![
                (MultiStack::new(1, 1), Some(0), 1), // Item at front
                (MultiStack::new(1, 1), None, 1),    // Item behind it
            ],
        );
        let belt_id = BeltId::new(0, 0);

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
        assert_eq!(base, vec![0, ITEM_SIZE]);

        // Query at future tick - distances should NOT change (stalled)
        let future_distances = entry.distances(RenderTick::at_tick(200)).to_vec();
        assert_eq!(
            future_distances, base,
            "stalled belt should maintain positions"
        );

        // Query at fractional tick - still stable
        let frac_distances = entry.distances(RenderTick::new(150, 0.5)).to_vec();
        assert_eq!(
            frac_distances, base,
            "stalled belt should maintain positions at fractional ticks"
        );
    }

    #[test]
    fn non_stalled_belt_interpolates_normally() {
        // Create a belt with items NOT at front (not stalled)
        let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
        belt.add_item(factory_core::logistics::Stack::new(1, 1));
        // Item is at back, not front - belt is not stalled

        let belt_id = BeltId::new(0, 0);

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
        let future_distances = entry.distances(RenderTick::at_tick(105));
        let expected = base.saturating_sub(5 * ITEM_SIZE);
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
            ITEM_SIZE * 5, // 5 slots
            ITEM_SIZE,
            0, // empty_space_front = 0 (item at front)
            0, // empty_space_back = 0 (completely full)
            vec![
                (MultiStack::with_multiplicity(1, 1, 5), None, 5), // 5 items packed together
            ],
        );
        let belt_id = BeltId::new(0, 0);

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
            vec![0, ITEM_SIZE, ITEM_SIZE * 2, ITEM_SIZE * 3, ITEM_SIZE * 4]
        );

        // At a future tick, distances should NOT change (stalled)
        let future = entry.distances(RenderTick::at_tick(200)).to_vec();
        assert_eq!(future, base, "stalled belt should not interpolate");

        // At fractional tick, distances should still NOT change
        let frac = entry.distances(RenderTick::new(150, 0.75)).to_vec();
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
            ITEM_SIZE * 8, // 8 slots
            ITEM_SIZE,
            ITEM_SIZE * 6, // empty_space_front = 6 slots gap
            0,             // empty_space_back = 0
            vec![
                (MultiStack::with_multiplicity(1, 1, 2), None, 2), // 2 items packed at back
            ],
        );
        let belt_id = BeltId::new(0, 0);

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
        assert_eq!(base, vec![ITEM_SIZE * 6, ITEM_SIZE * 7]);

        // After 3 ticks at speed=ITEM_SIZE, items should have moved 3 slots closer
        let after_3 = entry.distances(RenderTick::at_tick(103)).to_vec();
        assert_eq!(after_3, vec![ITEM_SIZE * 3, ITEM_SIZE * 4]);

        // At tick 100.5 (fractional), items should be at 5.5 slots from front
        let frac = entry.distances(RenderTick::new(100, 0.5)).to_vec();
        let expected_offset = (0.5 * ITEM_SIZE as f32) as u32;
        assert_eq!(
            frac,
            vec![
                ITEM_SIZE * 6 - expected_offset,
                ITEM_SIZE * 7 - expected_offset
            ]
        );
    }

    /// Test that sync panics (via debug_assert) when given an invalid belt state
    /// where multiplicity expansion would exceed belt length.
    ///
    /// In production, belt logic should never create such invalid states.
    /// This debug_assert catches bugs during development.
    #[test]
    #[should_panic(expected = "Belt item position")]
    #[cfg(debug_assertions)]
    fn sync_panics_on_invalid_multiplicity() {
        use factory_core::logistics::MultiStack;

        // Create an INVALID belt state where multiplicity would expand beyond belt length.
        // Belt: 5 slots (640 length), empty_space_front=256 (2 slots)
        // Item at distance 256 with multiplicity 4 would span [256, 768) - exceeds belt!
        // This is an invalid state, but with_state doesn't validate.
        let belt = Belt::with_state(
            ITEM_SIZE * 5, // 5 slots = 640
            ITEM_SIZE,
            ITEM_SIZE * 2, // empty_space_front = 256 (item starts at slot 2)
            0,             // empty_space_back = 0 (invalid: should be -128!)
            vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)], // multiplicity = 4
        );
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        // This should panic because position 640 == belt_length
        cache.sync(belt_id, &belt, 100);
    }
}
