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
//! recomputed when the observation tick changes.
//!
//! Items with multiplicity > 1 are expanded into individual entries at adjacent positions,
//! spaced by `ITEM_SIZE`. This simplifies rendering code by eliminating multiplicity handling.
//!
//! # Usage
//!
//! ```ignore
//! // After running a tick
//! let woken = segment.run(networks);
//!
//! // Sync woken belts to cache
//! belt_cache.sync_woken(&woken.belts, &segment.belts, segment.current_tick());
//!
//! // Per-frame: get mutable state and query distances
//! if let Some(state) = belt_cache.get_mut(belt_id) {
//!     let distances = state.distances(current_tick);
//!     let item_types = state.item_types();
//!
//!     for i in 0..state.len() {
//!         let distance = distances[i];
//!         let item_type = item_types[i];
//!         // Render item at distance...
//!     }
//! }
//! ```

use factory_core::logistics::Belt;
use factory_types::{BeltId, ITEM_SIZE, ItemType, Ticks};
use std::collections::HashMap;

/// Per-belt cache of item positions for efficient rendering.
///
/// Uses Structure-of-Arrays (SoA) layout for SIMD-friendly distance computation.
/// Distances are cached and only recomputed when the observation tick changes.
///
/// Items with multiplicity > 1 from the source `Belt` are expanded into separate
/// entries at adjacent positions (spaced by `ITEM_SIZE`), simplifying rendering code.
#[derive(Debug, Clone)]
pub struct LocalBeltState {
    /// Belt ID for correlation.
    belt_id: BeltId,
    /// Tick when positions were last synced from authoritative Belt.
    sync_tick: Ticks,
    /// Belt speed (distance per tick) for interpolation.
    speed: u32,
    /// Belt length (for bounds checking).
    length: u32,

    // SoA layout for base values (populated on sync)
    // Items with multiplicity > 1 are expanded into separate entries
    base_distances: Vec<u32>,
    item_types: Vec<ItemType>,
    item_counts: Vec<u16>,

    // Cached computed distances (populated lazily)
    cached_tick: Ticks,
    cached_distances: Vec<u32>,
}

impl LocalBeltState {
    /// Creates a new cache state for a belt.
    pub fn new(belt_id: BeltId) -> Self {
        Self {
            belt_id,
            sync_tick: 0,
            speed: 0,
            length: 0,
            base_distances: Vec::new(),
            item_types: Vec::new(),
            item_counts: Vec::new(),
            cached_tick: 0,
            cached_distances: Vec::new(),
        }
    }

    /// Syncs from authoritative Belt state.
    ///
    /// Call this when the belt is woken (executed) to update base positions.
    /// Items with multiplicity > 1 are expanded into separate entries at adjacent
    /// positions (spaced by `ITEM_SIZE`).
    pub fn sync(&mut self, belt: &Belt, tick: Ticks) {
        self.sync_tick = tick;
        self.speed = belt.speed();
        self.length = belt.length();

        // Clear SoA arrays
        self.base_distances.clear();
        self.item_types.clear();
        self.item_counts.clear();

        // Populate from belt's current state, expanding multiplicity
        for pos in belt.item_positions() {
            for m in 0..pos.multiplicity {
                self.base_distances
                    .push(pos.distance_from_front + m * ITEM_SIZE);
                self.item_types.push(pos.item_type);
                self.item_counts.push(pos.item_count);
            }
        }

        // Invalidate cached distances (will be recomputed on next access)
        self.cached_tick = tick.wrapping_sub(1); // Ensures recomputation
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

    /// Returns whether the cache is empty (no items).
    pub fn is_empty(&self) -> bool {
        self.base_distances.is_empty()
    }

    /// Returns the number of cached item entries.
    pub fn len(&self) -> usize {
        self.base_distances.len()
    }

    /// Returns computed distances at the given observation tick.
    ///
    /// Lazily recomputes if the tick has changed since the last call.
    /// The returned slice is contiguous for SIMD-friendly processing.
    pub fn distances(&mut self, tick: Ticks) -> &[u32] {
        if tick != self.cached_tick {
            self.recompute_distances(tick);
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

    /// Recomputes cached distances for the given tick.
    fn recompute_distances(&mut self, tick: Ticks) {
        let elapsed = tick.saturating_sub(self.sync_tick);
        let offset = (elapsed as u32).saturating_mul(self.speed);

        // Resize cached_distances to match base_distances
        self.cached_distances.clear();
        self.cached_distances.reserve(self.base_distances.len());

        // SIMD-friendly loop: subtract offset from all base distances
        for &base in &self.base_distances {
            self.cached_distances.push(base.saturating_sub(offset));
        }

        self.cached_tick = tick;
    }

    // ========================================================================
    // Display
    // ========================================================================

    /// Returns a string representation of the belt's cached state at the given tick.
    ///
    /// The format is: `F<[ _ _ _ _ _ _ _ _ ]` where:
    /// - `F<` indicates the front (output) direction
    /// - `_` represents an empty slot
    /// - Item types are shown using characters from [`Belt::item_type_char`]
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut state = LocalBeltState::new(belt_id);
    /// state.sync(&belt, 100);
    /// // Display at tick 105
    /// println!("{}", state.display(105));
    /// // Output: "F<[ * _ + _ _ _ _ _ ]"
    /// ```
    pub fn display(&mut self, tick: Ticks) -> String {
        let num_slots = (self.length / ITEM_SIZE) as usize;
        let mut slots: Vec<char> = vec!['_'; num_slots];

        // Recompute distances if needed (so we can access item_types freely)
        if tick != self.cached_tick {
            self.recompute_distances(tick);
        }

        // Fill in items at their positions
        for (i, &distance) in self.cached_distances.iter().enumerate() {
            let slot_idx = (distance / ITEM_SIZE) as usize;
            if slot_idx < num_slots {
                let char_for_item = Belt::item_type_char(self.item_types[i]);
                slots[slot_idx] = char_for_item;
            }
        }

        // Build the ASCII art string
        let slots_str: String = slots.iter().map(|c| format!(" {}", c)).collect();
        format!("F<[{} ]", slots_str)
    }
}

/// Manages belt position caches for all belts in a segment.
///
/// Provides efficient per-frame position queries with lazy sync on wake events.
#[derive(Debug, Clone, Default)]
pub struct LocalBeltCache {
    /// Cached state per belt ID.
    belts: HashMap<BeltId, LocalBeltState>,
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
            .or_insert_with(|| LocalBeltState::new(belt_id));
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

    /// Get cached state for a belt (immutable).
    pub fn get(&self, belt_id: BeltId) -> Option<&LocalBeltState> {
        self.belts.get(&belt_id)
    }

    /// Get cached state for a belt (mutable).
    ///
    /// Use this to call `distances(tick)` which may recompute cached values.
    pub fn get_mut(&mut self, belt_id: BeltId) -> Option<&mut LocalBeltState> {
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
        belt.add_item(factory_core::logistics::MultiStack {
            item_type: 1,
            item_count: 5,
            multiplicity: 1,
        });
        belt
    }

    #[test]
    fn sync_captures_positions() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let state = cache.get(belt_id).expect("belt should be cached");
        assert_eq!(state.sync_tick(), 100);
        assert_eq!(state.speed(), ITEM_SIZE);
        assert!(!state.is_empty());
        assert_eq!(state.len(), 1);
    }

    #[test]
    fn distances_applies_offset() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let state = cache.get_mut(belt_id).expect("belt should be cached");

        // Get base distance at sync tick
        let base_distance = state.base_distances()[0];

        // At sync tick, distances should match base
        let distances_at_sync = state.distances(100);
        assert_eq!(distances_at_sync[0], base_distance);

        // After 5 ticks, items should have moved by 5 * speed
        let distances_at_105 = state.distances(105);
        let expected_offset = 5 * ITEM_SIZE;
        assert_eq!(
            distances_at_105[0],
            base_distance.saturating_sub(expected_offset)
        );
    }

    #[test]
    fn soa_arrays_are_consistent() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        let state = cache.get(belt_id).expect("belt should be cached");

        // All SoA arrays should have the same length
        let len = state.len();
        assert_eq!(state.base_distances().len(), len);
        assert_eq!(state.item_types().len(), len);
        assert_eq!(state.item_counts().len(), len);

        // Check values
        assert_eq!(state.item_types()[0], 1);
        assert_eq!(state.item_counts()[0], 5);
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

        let state = cache.get_mut(belt_id).expect("belt should be cached");

        // First call computes
        let _ = state.distances(105);

        // Second call with same tick should return cached result
        // (We can't easily verify caching without internal inspection,
        // but we can verify the result is consistent)
        let distances1 = state.distances(105).to_vec();
        let distances2 = state.distances(105).to_vec();
        assert_eq!(distances1, distances2);

        // Different tick should recompute
        let distances3 = state.distances(110).to_vec();
        assert_ne!(distances1, distances3);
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

        let state = cache.get(belt_id).expect("belt should be cached");

        // Should have 3 individual entries, not 1 entry with multiplicity
        assert_eq!(state.len(), 3);

        // Each entry should have the same item type
        assert_eq!(state.item_types(), &[1, 1, 1]);

        // Distances should be spaced by ITEM_SIZE
        let distances = state.base_distances();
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

        let state = cache.get_mut(belt_id).expect("belt should be cached");

        // At sync tick, display should match the belt's display
        let local_display = state.display(100);
        let belt_display = belt.display();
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

        let state = cache.get_mut(belt_id).expect("belt should be cached");

        // Should display same as belt (first 3 slots filled with '*', last 2 empty)
        assert_eq!(state.display(100), "F<[ * * * _ _ ]");
        assert_eq!(state.display(100), belt.display());
    }
}
