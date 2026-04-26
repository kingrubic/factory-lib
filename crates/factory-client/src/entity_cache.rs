//! Unified entity cache infrastructure for observation management.
//!
//! This module provides the [`EntityCache`] container for managing observed entities
//! and their cached states. It handles:
//!
//! - Observation set management (sorted Vec for O(log n) lookup)
//! - Lazy cleanup of stale entries
//! - Sync-on-wake pattern for efficient updates
//!
//! # Design
//!
//! Each entity type (factory, belt) has its own cache entry type that knows how
//! to sync from its authoritative source. The [`EntityCache`] provides the common
//! infrastructure for tracking which entities are observed and managing their
//! cached entries.
//!
//! Per-entry sync glue is dispatched via the [`SyncFromSegment`] /
//! [`SyncFromWorldRef`] traits — each entry type implements one (or both),
//! and [`EntityCache::sync_from_segment`] / [`EntityCache::sync_from_world_ref`]
//! iterate the observed set calling the trait method for each id, pruning
//! ones that signal `false`. The trait signature is forward-compatible with
//! dirty tracking: when a `dirty` sidecar is added later, parallel
//! `sync_dirty_from_*` methods will iterate the dirty set instead of the
//! observed set without changing entry-side impls.

use std::collections::HashMap;
use std::hash::Hash;

use factory_core::world::WorldRef;
use factory_core::world::segment::Segment;
use factory_types::Ticks;

/// Trait for entity IDs used in observation caches.
pub trait EntityId: Copy + Eq + Hash + Ord {
    /// Returns the index for array-based lookup.
    fn idx(&self) -> usize;
}

// Implement EntityId for factory and belt IDs
impl EntityId for factory_types::FactoryId {
    fn idx(&self) -> usize {
        (*self).idx()
    }
}

impl EntityId for factory_types::BeltId {
    fn idx(&self) -> usize {
        (*self).idx()
    }
}

impl EntityId for factory_types::ActivePowerBufferId {
    fn idx(&self) -> usize {
        self.0 as usize
    }
}

impl EntityId for factory_types::StationId {
    fn idx(&self) -> usize {
        (*self).idx()
    }
}

impl EntityId for factory_types::RouterId {
    fn idx(&self) -> usize {
        (*self).idx()
    }
}

impl EntityId for factory_types::StorageId {
    fn idx(&self) -> usize {
        (*self).idx()
    }
}

/// Per-entry sync glue for cache entries whose authoritative source is a
/// [`Segment`]. Implemented by per-segment cache entries (e.g. station,
/// router, storage). Return `false` to signal that `id` is gone from the
/// segment — the cache will prune both the entry and the observation slot.
pub trait SyncFromSegment {
    type Id: EntityId;
    fn sync_from_segment(&mut self, id: Self::Id, segment: &Segment, tick: Ticks) -> bool;
}

/// Per-entry sync glue for cache entries whose authoritative source is a
/// world-scoped [`WorldRef`]. Implemented by per-world cache entries (e.g.
/// active power buffer). Return `false` to signal that `id` is gone from the
/// world — the cache will prune both the entry and the observation slot.
pub trait SyncFromWorldRef {
    type Id: EntityId;
    fn sync_from_world_ref(&mut self, id: Self::Id, world: &WorldRef<'_>, tick: Ticks) -> bool;
}

/// Container for observed entities and their cached states.
///
/// Manages a set of observed entity IDs and their associated cache entries.
/// Provides O(log n) lookup for observation checks via sorted Vec, and O(1)
/// lookup for cached entries via HashMap.
///
/// # Type Parameters
///
/// - `Id`: The entity ID type (e.g., `FactoryId`, `BeltId`)
/// - `Entry`: The cache entry type (e.g., `FactoryCacheEntry`, `BeltCacheEntry`)
#[derive(Debug, Clone)]
pub struct EntityCache<Id, Entry> {
    /// Entity IDs to observe, kept sorted for binary search.
    observed: Vec<Id>,
    /// Cached entries per entity ID.
    entries: HashMap<Id, Entry>,
    /// Whether stale entries need cleanup.
    needs_cleanup: bool,
}

impl<Id: EntityId, Entry: Default> Default for EntityCache<Id, Entry> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id: EntityId, Entry: Default> EntityCache<Id, Entry> {
    /// Creates a new empty entity cache.
    pub fn new() -> Self {
        Self {
            observed: Vec::new(),
            entries: HashMap::new(),
            needs_cleanup: false,
        }
    }

    // === Observation Set Management ===

    /// Returns the observed entity IDs (sorted).
    pub fn observed(&self) -> &[Id] {
        &self.observed
    }

    /// Returns the number of observed entities.
    pub fn observed_count(&self) -> usize {
        self.observed.len()
    }

    /// Sets the observed entities (replaces current set).
    ///
    /// Use this for bulk updates after camera frustum culling.
    /// The IDs will be sorted internally for efficient lookup.
    pub fn set_observed(&mut self, ids: &[Id]) {
        self.observed.clear();
        self.observed.extend_from_slice(ids);
        self.observed.sort_unstable();
        self.observed.dedup();
        self.needs_cleanup = true;
    }

    /// Adds an entity to the observation set.
    ///
    /// No-op if already observed. Maintains sorted order.
    pub fn observe(&mut self, id: Id) {
        match self.observed.binary_search(&id) {
            Ok(_) => {} // Already observed
            Err(pos) => self.observed.insert(pos, id),
        }
    }

    /// Removes an entity from the observation set.
    ///
    /// The cached entry is kept until cleanup to avoid HashMap churn.
    pub fn unobserve(&mut self, id: Id) {
        if let Ok(pos) = self.observed.binary_search(&id) {
            self.observed.remove(pos);
            self.needs_cleanup = true;
        }
    }

    /// Returns whether an entity is being observed.
    pub fn is_observed(&self, id: Id) -> bool {
        self.observed.binary_search(&id).is_ok()
    }

    // === Cache Entry Access ===

    /// Returns the number of cached entries.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Gets a cached entry (immutable).
    pub fn get(&self, id: Id) -> Option<&Entry> {
        self.entries.get(&id)
    }

    /// Gets a cached entry (mutable).
    pub fn get_mut(&mut self, id: Id) -> Option<&mut Entry> {
        self.entries.get_mut(&id)
    }

    /// Gets or creates a cached entry for an entity.
    ///
    /// Returns a mutable reference to the entry, creating a default one if needed.
    pub fn get_or_create(&mut self, id: Id) -> &mut Entry {
        self.entries.entry(id).or_default()
    }

    /// Inserts or updates a cached entry.
    pub fn insert(&mut self, id: Id, entry: Entry) {
        self.entries.insert(id, entry);
    }

    /// Removes a cached entry.
    pub fn remove(&mut self, id: Id) -> Option<Entry> {
        self.entries.remove(&id)
    }

    /// Returns an iterator over all cached entries.
    pub fn entries(&self) -> impl Iterator<Item = (&Id, &Entry)> {
        self.entries.iter()
    }

    /// Returns a mutable iterator over all cached entries.
    pub fn entries_mut(&mut self) -> impl Iterator<Item = (&Id, &mut Entry)> {
        self.entries.iter_mut()
    }

    // === Cleanup ===

    /// Removes stale entries from the cache.
    ///
    /// Call periodically (not every frame) to free memory from unobserved entities.
    pub fn cleanup_stale(&mut self) {
        if self.needs_cleanup {
            self.entries
                .retain(|id, _| self.observed.binary_search(id).is_ok());
            self.needs_cleanup = false;
        }
    }

    /// Clears all observed entities and cached entries.
    pub fn clear(&mut self) {
        self.observed.clear();
        self.entries.clear();
        self.needs_cleanup = false;
    }
}

impl<Id, Entry> EntityCache<Id, Entry>
where
    Id: EntityId,
    Entry: Default + SyncFromSegment<Id = Id>,
{
    /// Iterates every observed id and calls the entry's
    /// [`SyncFromSegment::sync_from_segment`] impl, pruning ids whose impl
    /// returns `false`. Allocation-free in the steady state (the prune
    /// scratch `Vec` only allocates when something is pruned).
    ///
    /// Disjoint field destructure (`observed` / `entries`) lets the loop
    /// hold `&Vec<Id>` while each iteration takes `&mut Entry` from
    /// `entries` — no per-tick `cache.observed().to_vec()` clone.
    pub fn sync_from_segment(&mut self, segment: &Segment, tick: Ticks) {
        let Self {
            observed, entries, ..
        } = self;
        let mut prune: Vec<Id> = Vec::new();
        for &id in observed.iter() {
            let entry = entries.entry(id).or_default();
            if !entry.sync_from_segment(id, segment, tick) {
                prune.push(id);
            }
        }
        if !prune.is_empty() {
            for id in &prune {
                entries.remove(id);
            }
            // `prune` is built by iterating `observed` in order, so it's
            // already sorted — binary_search is valid. Retain leaves
            // `entries` and `observed` in sync, so `needs_cleanup` stays
            // unchanged (no orphans for cleanup_stale to scan).
            observed.retain(|id| prune.binary_search(id).is_err());
        }
    }
}

impl<Id, Entry> EntityCache<Id, Entry>
where
    Id: EntityId,
    Entry: Default + SyncFromWorldRef<Id = Id>,
{
    /// World-source sibling of [`EntityCache::sync_from_segment`]. Iterates
    /// observed ids, dispatches to [`SyncFromWorldRef::sync_from_world_ref`],
    /// prunes on `false`. Same disjoint-borrow shape; allocation-free in the
    /// steady state.
    pub fn sync_from_world_ref(&mut self, world: &WorldRef<'_>, tick: Ticks) {
        let Self {
            observed, entries, ..
        } = self;
        let mut prune: Vec<Id> = Vec::new();
        for &id in observed.iter() {
            let entry = entries.entry(id).or_default();
            if !entry.sync_from_world_ref(id, world, tick) {
                prune.push(id);
            }
        }
        if !prune.is_empty() {
            for id in &prune {
                entries.remove(id);
            }
            // See `sync_from_segment` — prune is sorted, retain keeps
            // entries and observed in sync, no needs_cleanup change.
            observed.retain(|id| prune.binary_search(id).is_err());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::FactoryId;

    fn make_id(idx: u16) -> FactoryId {
        FactoryId::new(idx)
    }

    #[derive(Debug, Clone, Default, PartialEq)]
    struct TestEntry {
        value: i32,
    }

    #[test]
    fn new_cache_is_empty() {
        let cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        assert_eq!(cache.observed_count(), 0);
        assert_eq!(cache.entry_count(), 0);
    }

    #[test]
    fn set_observed_sorts_and_dedupes() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        cache.set_observed(&[make_id(3), make_id(1), make_id(2), make_id(1)]);

        assert_eq!(cache.observed_count(), 3);
        assert!(cache.is_observed(make_id(1)));
        assert!(cache.is_observed(make_id(2)));
        assert!(cache.is_observed(make_id(3)));
        assert!(!cache.is_observed(make_id(4)));
    }

    #[test]
    fn observe_maintains_sorted_order() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        cache.observe(make_id(3));
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.observe(make_id(1)); // Duplicate

        assert_eq!(cache.observed_count(), 3);
        assert_eq!(cache.observed(), &[make_id(1), make_id(2), make_id(3)]);
    }

    #[test]
    fn unobserve_removes_from_set() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.observe(make_id(3));

        cache.unobserve(make_id(2));

        assert_eq!(cache.observed_count(), 2);
        assert!(cache.is_observed(make_id(1)));
        assert!(!cache.is_observed(make_id(2)));
        assert!(cache.is_observed(make_id(3)));
    }

    #[test]
    fn get_or_create_works() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        {
            let entry = cache.get_or_create(make_id(1));
            entry.value = 42;
        }

        assert_eq!(cache.entry_count(), 1);
        assert_eq!(cache.get(make_id(1)).unwrap().value, 42);

        // Get again should return same entry
        {
            let entry = cache.get_or_create(make_id(1));
            assert_eq!(entry.value, 42);
        }
    }

    #[test]
    fn cleanup_removes_unobserved_entries() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        // Observe and create entries
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.get_or_create(make_id(1)).value = 1;
        cache.get_or_create(make_id(2)).value = 2;

        assert_eq!(cache.entry_count(), 2);

        // Unobserve one - entry still exists (lazy cleanup)
        cache.unobserve(make_id(1));
        assert_eq!(cache.entry_count(), 2);

        // Cleanup removes stale entry
        cache.cleanup_stale();
        assert_eq!(cache.entry_count(), 1);
        assert!(cache.get(make_id(1)).is_none());
        assert!(cache.get(make_id(2)).is_some());
    }

    #[test]
    fn clear_removes_everything() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();

        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.get_or_create(make_id(1));
        cache.get_or_create(make_id(2));

        cache.clear();

        assert_eq!(cache.observed_count(), 0);
        assert_eq!(cache.entry_count(), 0);
    }
}
