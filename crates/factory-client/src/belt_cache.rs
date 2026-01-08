//! Belt position caching for efficient rendering.
//!
//! This module provides client-local caching of belt item positions for efficient
//! per-frame rendering. Instead of re-iterating belt item queues every frame,
//! positions are cached at sync points and interpolated using simple offset arithmetic.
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
//! This module caches base positions on wake events and applies the offset per-frame,
//! avoiding expensive queue iteration.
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
//! // Per-frame: query positions with interpolation
//! for belt_id in visible_belts {
//!     if let Some(positions) = belt_cache.positions_at(belt_id, current_tick) {
//!         for pos in positions {
//!             // pos.distance_from_front is already interpolated
//!         }
//!     }
//! }
//! ```

use factory_core::logistics::{Belt, BeltItemPosition};
use factory_types::{BeltId, ItemType, Ticks};
use std::collections::HashMap;

/// Cached belt item for position interpolation.
///
/// Stores base position at sync time for cheap per-frame interpolation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CachedBeltItem {
    /// Item type identifier.
    pub item_type: ItemType,
    /// Number of items in this stack.
    pub item_count: u16,
    /// Distance from belt front at sync_tick (base for interpolation).
    pub base_distance: u32,
    /// Number of identical stacks following contiguously.
    pub multiplicity: u32,
}

/// Per-belt cache of item positions for efficient rendering.
#[derive(Debug, Clone)]
pub struct LocalBeltState {
    /// Belt ID for correlation.
    pub belt_id: BeltId,
    /// Tick when positions were last synced from authoritative Belt.
    pub sync_tick: Ticks,
    /// Belt speed (distance per tick) for interpolation.
    pub speed: u32,
    /// Belt length (for bounds checking).
    pub length: u32,
    /// Cached item positions at sync_tick.
    pub items: Vec<CachedBeltItem>,
}

impl LocalBeltState {
    /// Creates a new cache state for a belt.
    pub fn new(belt_id: BeltId) -> Self {
        Self {
            belt_id,
            sync_tick: 0,
            speed: 0,
            length: 0,
            items: Vec::new(),
        }
    }

    /// Syncs from authoritative Belt state.
    ///
    /// Call this when the belt is woken (executed) to update base positions.
    pub fn sync(&mut self, belt: &Belt, tick: Ticks) {
        self.sync_tick = tick;
        self.speed = belt.speed();
        self.length = belt.length();

        // Clear and rebuild items from belt's current state
        self.items.clear();
        for pos in belt.item_positions() {
            self.items.push(CachedBeltItem {
                item_type: pos.item_type,
                item_count: pos.item_count,
                base_distance: pos.distance_from_front,
                multiplicity: pos.multiplicity,
            });
        }
    }

    /// Returns whether the cache is empty (no items).
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Returns the number of cached items.
    pub fn item_count(&self) -> usize {
        self.items.len()
    }

    /// Get item positions at observation tick with interpolation.
    ///
    /// Computes positions by applying elapsed time offset to base positions.
    /// This is O(n) but with simple arithmetic per item.
    pub fn positions_at(
        &self,
        observation_tick: Ticks,
    ) -> impl Iterator<Item = BeltItemPosition> + '_ {
        let elapsed = observation_tick.saturating_sub(self.sync_tick);
        let offset = (elapsed as u32).saturating_mul(self.speed);

        self.items.iter().map(move |item| BeltItemPosition {
            item_type: item.item_type,
            item_count: item.item_count,
            distance_from_front: item.base_distance.saturating_sub(offset),
            multiplicity: item.multiplicity,
        })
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

    /// Get cached state for a belt.
    pub fn get(&self, belt_id: BeltId) -> Option<&LocalBeltState> {
        self.belts.get(&belt_id)
    }

    /// Get positions for a belt at observation tick.
    ///
    /// Returns `None` if the belt is not in the cache (not yet synced).
    /// Positions are interpolated based on elapsed time since sync.
    pub fn positions_at(
        &self,
        belt_id: BeltId,
        observation_tick: Ticks,
    ) -> Option<impl Iterator<Item = BeltItemPosition> + '_> {
        self.belts
            .get(&belt_id)
            .map(|state| state.positions_at(observation_tick))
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
        assert_eq!(state.sync_tick, 100);
        assert_eq!(state.speed, ITEM_SIZE);
        assert!(!state.is_empty());
    }

    #[test]
    fn positions_at_applies_offset() {
        let belt = make_test_belt();
        let belt_id = BeltId::new(0, 0);

        let mut cache = LocalBeltCache::new();
        cache.sync(belt_id, &belt, 100);

        // At sync tick, positions should match base
        let positions_at_sync: Vec<_> = cache.positions_at(belt_id, 100).unwrap().collect();
        assert!(!positions_at_sync.is_empty());
        let base_distance = positions_at_sync[0].distance_from_front;

        // After 5 ticks, items should have moved by 5 * speed
        let positions_at_105: Vec<_> = cache.positions_at(belt_id, 105).unwrap().collect();
        let expected_offset = 5 * ITEM_SIZE;
        assert_eq!(
            positions_at_105[0].distance_from_front,
            base_distance.saturating_sub(expected_offset)
        );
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
}
