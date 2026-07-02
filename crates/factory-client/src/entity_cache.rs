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
//! ones that signal `false`. Parallel [`EntityCache::sync_dirty_from_segment`]
//! / [`EntityCache::sync_dirty_from_world_ref`] consume only the `dirty`
//! sidecar — populated by [`EntityCache::mark_dirty`] from sim-side dirty
//! signals — for caches whose entries are mostly idle between mutations.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::world::WorldRef;
use factory_core::world::segment::Segment;
use factory_drone::SegmentSpatialState;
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

impl EntityId for factory_types::PowerBufferId {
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
    fn sync_from_segment(
        &mut self,
        id: Self::Id,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool;
}

/// Sibling of [`SyncFromSegment`] for cache entries that also need
/// spatial-owned per-station state.
/// Currently only `StationCacheEntry` — its cached `StationInfo`
/// carries `coordinates` / `network_id`, which live on
/// `factory_drone::SegmentStationSpatialIndex`.
///
/// Migrate other entries here when they need spatial state; do **not**
/// extend [`SyncFromSegment`] with a spatial parameter — that would
/// force every implementer (router, storage, …) to carry an unused
/// argument, breaking the per-entity sync abstraction.
pub trait SyncFromSegmentAndSpatial {
    type Id: EntityId;
    fn sync_from_segment_and_spatial(
        &mut self,
        id: Self::Id,
        segment: &Segment,
        spatial: &SegmentSpatialState,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool;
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
    /// IDs whose entries need re-syncing on the next `sync_dirty_from_*` call.
    /// Invariant: `dirty ⊆ observed` — `mark_dirty` is a no-op for unobserved
    /// ids; `unobserve` and `cleanup_stale` drop stale dirty bits.
    dirty: HashSet<Id>,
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
            dirty: HashSet::new(),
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
    /// The cached entry is kept until cleanup to avoid HashMap churn. The
    /// dirty bit is dropped immediately to preserve `dirty ⊆ observed`.
    pub fn unobserve(&mut self, id: Id) {
        if let Ok(pos) = self.observed.binary_search(&id) {
            self.observed.remove(pos);
            self.needs_cleanup = true;
        }
        self.dirty.remove(&id);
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
    /// Also drops dirty bits for entries that were just removed — defensive,
    /// since `unobserve` already clears dirty (`dirty ⊆ observed` invariant).
    pub fn cleanup_stale(&mut self) {
        if self.needs_cleanup {
            self.entries
                .retain(|id, _| self.observed.binary_search(id).is_ok());
            self.needs_cleanup = false;
            // Defensive: re-establish `dirty ⊆ entries` after the retain. The
            // unobserve path already removes from dirty, but a direct
            // `entries.remove`-then-no-op-on-observed scenario could leave a
            // stale dirty bit otherwise.
            self.dirty.retain(|id| self.entries.contains_key(id));
        }
    }

    /// Clears all observed entities and cached entries.
    pub fn clear(&mut self) {
        self.observed.clear();
        self.entries.clear();
        self.needs_cleanup = false;
        self.dirty.clear();
    }

    // === Dirty Tracking ===

    /// Marks `id` dirty so the next `sync_dirty_from_segment` /
    /// `sync_dirty_from_world_ref` call re-syncs its entry. No-op if `id`
    /// is not currently observed (preserves `dirty ⊆ observed`).
    pub fn mark_dirty(&mut self, id: Id) {
        if self.is_observed(id) {
            self.dirty.insert(id);
        }
    }

    /// Marks every observed id dirty. Useful for "always-dirty" caches that
    /// re-sync every entry per tick (e.g. tick-driven energy/charge state).
    /// O(n) in the observation set size — for small dirty sets prefer
    /// per-call `mark_dirty`.
    pub fn mark_all_dirty(&mut self) {
        self.dirty.extend(self.observed.iter().copied());
    }

    /// Returns the number of dirty entries pending sync.
    pub fn dirty_count(&self) -> usize {
        self.dirty.len()
    }

    /// Drains the dirty set and applies a per-id sync closure, pruning ids
    /// whose closure returns `false`. Shared body for the trait-dispatched
    /// [`EntityCache::sync_dirty_from_segment`] and
    /// [`EntityCache::sync_dirty_from_world_ref`] drivers — also the
    /// surface unit tests exercise (production callers go through the
    /// trait wrappers).
    fn sync_dirty_with<F>(&mut self, mut sync_one: F)
    where
        F: FnMut(Id, &mut Entry) -> bool,
    {
        let Self {
            observed,
            entries,
            dirty,
            ..
        } = self;
        if dirty.is_empty() {
            return;
        }
        let mut prune: Vec<Id> = Vec::new();
        for id in dirty.drain() {
            let entry = entries.entry(id).or_default();
            if !sync_one(id, entry) {
                prune.push(id);
            }
        }
        if !prune.is_empty() {
            for id in &prune {
                entries.remove(id);
            }
            // `dirty.drain()` returns ids in unspecified order, so sort
            // before binary_search-based retain.
            prune.sort_unstable();
            observed.retain(|id| prune.binary_search(id).is_err());
        }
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
    pub fn sync_from_segment(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let Self {
            observed, entries, ..
        } = self;
        let mut prune: Vec<Id> = Vec::new();
        for &id in observed.iter() {
            let entry = entries.entry(id).or_default();
            if !entry.sync_from_segment(id, segment, slot_limit_registry, tick) {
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

    /// Drains the dirty set and syncs only those entries from the segment.
    /// Same prune-on-`false` contract as [`EntityCache::sync_from_segment`]:
    /// an entry whose impl returns `false` is removed from both `entries`
    /// and `observed`.
    ///
    /// `dirty` is cleared as a side effect — every dirty id is consumed
    /// regardless of sync outcome. Callers re-mark dirty for the next tick
    /// via [`EntityCache::mark_dirty`].
    pub fn sync_dirty_from_segment(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        self.sync_dirty_with(|id, entry| {
            entry.sync_from_segment(id, segment, slot_limit_registry, tick)
        });
    }
}

impl<Id, Entry> EntityCache<Id, Entry>
where
    Id: EntityId,
    Entry: Default + SyncFromSegmentAndSpatial<Id = Id>,
{
    /// Spatial-aware sibling of [`EntityCache::sync_from_segment`]:
    /// joins `segment` with the segment's
    /// `SegmentSpatialState` for every observed id. Prune-on-`false`
    /// contract identical to `sync_from_segment`.
    pub fn sync_from_segment_and_spatial(
        &mut self,
        segment: &Segment,
        spatial: &SegmentSpatialState,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let Self {
            observed, entries, ..
        } = self;
        let mut prune: Vec<Id> = Vec::new();
        for &id in observed.iter() {
            let entry = entries.entry(id).or_default();
            if !entry.sync_from_segment_and_spatial(id, segment, spatial, slot_limit_registry, tick)
            {
                prune.push(id);
            }
        }
        if !prune.is_empty() {
            for id in &prune {
                entries.remove(id);
            }
            observed.retain(|id| prune.binary_search(id).is_err());
        }
    }

    /// Spatial-aware sibling of [`EntityCache::sync_dirty_from_segment`].
    /// Drains the dirty set; same prune-on-`false`
    /// contract.
    pub fn sync_dirty_from_segment_and_spatial(
        &mut self,
        segment: &Segment,
        spatial: &SegmentSpatialState,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        self.sync_dirty_with(|id, entry| {
            entry.sync_from_segment_and_spatial(id, segment, spatial, slot_limit_registry, tick)
        });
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

    /// World-source sibling of [`EntityCache::sync_dirty_from_segment`].
    /// Drains the dirty set and syncs only those entries; same
    /// prune-on-`false` contract as the iterate-all driver.
    pub fn sync_dirty_from_world_ref(&mut self, world: &WorldRef<'_>, tick: Ticks) {
        self.sync_dirty_with(|id, entry| entry.sync_from_world_ref(id, world, tick));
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

    // === Dirty tracking tests ===

    #[test]
    fn new_cache_has_empty_dirty_set() {
        let cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        assert_eq!(cache.dirty_count(), 0);
        assert!(cache.dirty.is_empty());
    }

    #[test]
    fn mark_dirty_observed_id_inserts_into_dirty_set() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));

        cache.mark_dirty(make_id(1));

        assert_eq!(cache.dirty_count(), 1);
        assert!(cache.dirty.contains(&make_id(1)));
        assert!(!cache.dirty.contains(&make_id(2)));
    }

    #[test]
    fn mark_dirty_unobserved_id_is_noop() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));

        // id 99 is not observed — must not be inserted.
        cache.mark_dirty(make_id(99));

        assert_eq!(cache.dirty_count(), 0);
    }

    #[test]
    fn mark_dirty_idempotent() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));

        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(1));

        assert_eq!(cache.dirty_count(), 1);
    }

    #[test]
    fn mark_all_dirty_inserts_every_observed_id() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.observe(make_id(3));

        cache.mark_all_dirty();

        assert_eq!(cache.dirty_count(), 3);
        assert!(cache.dirty.contains(&make_id(1)));
        assert!(cache.dirty.contains(&make_id(2)));
        assert!(cache.dirty.contains(&make_id(3)));
    }

    #[test]
    fn unobserve_clears_dirty_bit() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(2));

        cache.unobserve(make_id(1));

        assert_eq!(cache.dirty_count(), 1);
        assert!(!cache.dirty.contains(&make_id(1)));
        assert!(cache.dirty.contains(&make_id(2)));
    }

    #[test]
    fn cleanup_stale_drops_dirty_for_stale_entries() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.get_or_create(make_id(1));
        cache.get_or_create(make_id(2));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(2));

        // Manually break the `dirty ⊆ observed` invariant: simulate a path
        // where the entry got dropped without going through unobserve. The
        // cleanup_stale defensive retain must drop the orphan dirty bit.
        cache.unobserve(make_id(1));
        // unobserve already cleared dirty[1], but cleanup_stale should still
        // hold the invariant after running.
        cache.cleanup_stale();

        assert_eq!(cache.dirty_count(), 1);
        assert!(cache.dirty.contains(&make_id(2)));
    }

    #[test]
    fn clear_drops_dirty() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(2));

        cache.clear();

        assert_eq!(cache.dirty_count(), 0);
    }

    // sync_dirty_with tests — the production sync_dirty_from_segment /
    // sync_dirty_from_world_ref both delegate to sync_dirty_with, so testing
    // it directly covers their drain/prune semantics without needing a real
    // Segment fixture. Integration tests in factory-client/tests/modes.rs
    // cover the trait dispatch end-to-end (added in PRs 3+).

    #[test]
    fn sync_dirty_with_iterates_only_dirty_entries() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.observe(make_id(3));
        cache.mark_dirty(make_id(2));

        let mut visited = Vec::new();
        cache.sync_dirty_with(|id, entry| {
            visited.push(id);
            entry.value = id.idx() as i32;
            true
        });

        assert_eq!(visited, vec![make_id(2)]);
        assert!(cache.get(make_id(1)).is_none(), "clean entry untouched");
        assert_eq!(cache.get(make_id(2)).unwrap().value, 2);
        assert!(cache.get(make_id(3)).is_none(), "clean entry untouched");
    }

    #[test]
    fn sync_dirty_with_clears_dirty_after_sync() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(2));

        cache.sync_dirty_with(|_, _| true);

        assert_eq!(cache.dirty_count(), 0);
    }

    #[test]
    fn sync_dirty_with_empty_dirty_set_is_noop() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));

        let mut called = false;
        cache.sync_dirty_with(|_, _| {
            called = true;
            true
        });

        assert!(!called, "closure must not run when dirty set is empty");
        assert!(cache.is_observed(make_id(1)), "observation set unchanged");
    }

    #[test]
    fn sync_dirty_with_prunes_on_false_and_unobserves() {
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        cache.observe(make_id(1));
        cache.observe(make_id(2));
        cache.observe(make_id(3));
        cache.mark_dirty(make_id(1));
        cache.mark_dirty(make_id(2));
        cache.mark_dirty(make_id(3));

        // Mid-id returns false → must be pruned from entries AND observed.
        cache.sync_dirty_with(|id, entry| {
            entry.value = id.idx() as i32;
            id != make_id(2)
        });

        assert!(cache.get(make_id(1)).is_some());
        assert!(
            cache.get(make_id(2)).is_none(),
            "false-return entry pruned from entries"
        );
        assert!(cache.get(make_id(3)).is_some());

        assert!(cache.is_observed(make_id(1)));
        assert!(
            !cache.is_observed(make_id(2)),
            "false-return entry pruned from observed"
        );
        assert!(cache.is_observed(make_id(3)));

        assert_eq!(cache.dirty_count(), 0);
    }

    #[test]
    fn sync_dirty_with_prune_handles_unsorted_drain_order() {
        // HashSet::drain order is unspecified — verify the prune path
        // sorts before binary-searching observed.retain. This tests the
        // sort_unstable() call inside sync_dirty_with.
        let mut cache: EntityCache<FactoryId, TestEntry> = EntityCache::new();
        for i in 0..32 {
            cache.observe(make_id(i));
        }
        cache.mark_all_dirty();

        // Prune every other id, regardless of drain order.
        cache.sync_dirty_with(|id, _| id.idx() % 2 == 0);

        for i in 0..32 {
            let observed = cache.is_observed(make_id(i));
            let entry = cache.get(make_id(i)).is_some();
            if i % 2 == 0 {
                assert!(observed, "even id {i} retained");
                // entries.entry().or_default() created the entry on dirty
                // sync — kept because closure returned true.
                assert!(entry, "even id {i} entry retained");
            } else {
                assert!(!observed, "odd id {i} pruned from observed");
                assert!(!entry, "odd id {i} pruned from entries");
            }
        }
    }
}
