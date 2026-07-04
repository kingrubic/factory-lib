//! SoA-style tombstoned container for segment-local `Storage` entities.
//!
//! `StorageArrays` is the home of `Segment.storages`. It wraps a
//! `Vec<Storage>` with the standard tombstone/generation lifecycle fields
//! emitted by `impl_tombstoned_arrays!` so that freed slots can be reused
//! without shuffling indices (no swap-remove) and wire-level stale-ref
//! detection has a per-slot generation sidecar to consult.
//!
//! # Lifecycle atomicity
//!
//! The `add`, `remove`, `mark_removed`, and `allocate` methods are the only
//! sanctioned slot-lifecycle mutators. All other methods treat slot state as
//! read-only. Any new lifecycle-mutating method **must** update `is_alive`,
//! `free_list`, and `generations` in the same function body. The sidecar
//! invariant that `Universe::validate_storage_ref` relies on is structural: the
//! mint and bump points live here and cannot be bypassed by a disjoint
//! borrow.
//!
//! # Why single-Vec instead of splitting `Storage` into parallel Vecs
//!
//! `Storage` carries an owned `Vec<Option<Stack>>` slot buffer plus a
//! handful of small counters. Splitting those fields across parallel Vecs
//! would not improve cache density — the hot path is the nested slot buffer
//! itself, not the header. A single-Vec SoA is fine
//! when splitting is not worth it; the lifecycle machinery is identical.

use crate::logistics::storage::Storage;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{StorageGeneration, StorageId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

/// Tombstoned SoA container for `Storage` entities.
///
/// See the module docs for the lifecycle atomicity rule: `add` / `remove` /
/// `mark_removed` are the only sanctioned lifecycle mutators.
#[derive(Debug, Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StorageArrays {
    /// Per-slot `Storage` values. Dead slots keep a placeholder entry so
    /// positional indexing remains stable; callers must consult `is_alive`
    /// before reading them as live state.
    items: Vec<Storage>,
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Per-slot generation counters. Bumped on slot reuse via `add`. Used
    /// only by `Universe::validate_storage_ref` for wire-level ABA protection;
    /// `is_valid` itself is pure liveness on the narrow-id path.
    generations: Vec<StorageGeneration>,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    StorageArrays,
    StorageId,
    narrow,
    u16,
    generation = StorageGeneration,
    columns = [items]
);

impl StorageArrays {
    /// Creates an empty container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a storage and returns its `StorageId`.
    ///
    /// Reuses a freed slot if one exists (bumping the per-slot generation)
    /// or pushes a fresh slot at the tail (generation starts at 0).
    pub fn add(&mut self, storage: Storage) -> StorageId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.items[idx] = storage;
            self.dead_count -= 1;
            StorageId::new(reuse_idx)
        } else {
            let idx = self.items.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "StorageId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(StorageGeneration::ZERO);
            self.items.push(storage);
            StorageId::new(idx as u16)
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

    /// Removes a storage by ID, tombstoning the slot.
    ///
    /// Returns `true` if the slot was live and has been tombstoned, `false`
    /// if the ID was already dead or out of range. The storage value is
    /// released via `Storage::clear_for_tombstone`, dropping the
    /// `Vec<Option<Stack>>` slot buffer so dead slots don't retain heap
    /// or bloat `UniverseSnapshot` payloads. Positional reads into `items()`
    /// stay stable (the `Vec<Storage>` length is unchanged), but callers
    /// must still consult `is_alive` before treating a slot as live.
    ///
    /// `tracking` (if `Some`) gets the storage's bit set in
    /// `storage_removed` so client cache pruning can observe the
    /// tombstone. Pass `None` for server-only builds that don't track
    /// cache state.
    pub fn remove(
        &mut self,
        id: StorageId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        self.items[id.idx()].clear_for_tombstone();
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_storage_removed(self.items.len(), id);
        }
        true
    }

    /// Returns the raw backing slice.
    ///
    /// Slots may be dead (tombstoned); callers that need to distinguish
    /// live from dead slots should consult [`Self::is_valid`].
    #[inline]
    pub fn items(&self) -> &[Storage] {
        &self.items
    }

    /// Mutable access to the raw backing slice.
    ///
    /// Lifecycle invariants (the `is_alive`/`generations`/`free_list`
    /// atomicity rule) are the caller's responsibility — this is for
    /// in-place mutation of an already-allocated live slot only. To add
    /// or remove slots, use [`Self::add`] or [`Self::remove`].
    #[inline]
    pub fn items_mut(&mut self) -> &mut [Storage] {
        &mut self.items
    }

    /// Returns a reference to the storage at `id`, or `None` if the slot is
    /// dead or out of range.
    #[inline]
    pub fn get(&self, id: StorageId) -> Option<&Storage> {
        if !self.is_valid(id) {
            return None;
        }
        self.items.get(id.idx())
    }

    /// Returns a mutable reference to the storage at `id`, or `None` if
    /// the slot is dead or out of range.
    #[inline]
    pub fn get_mut(&mut self, id: StorageId) -> Option<&mut Storage> {
        if !self.is_valid(id) {
            return None;
        }
        self.items.get_mut(id.idx())
    }

    /// Returns the raw slot count (live + dead).
    ///
    /// Prefer `alive_count()` for iteration bookkeeping; this is only for
    /// positional indexing into parallel Vecs (e.g., `layer_storages`).
    #[inline]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns `true` if there are no slots at all (live or dead).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Checks internal tombstone invariants (only compiled with the
    /// `sanity-check` feature).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        self.sanity_check_tombstone_invariants(self.items.len());
    }
}

impl PartialEq for StorageArrays {
    fn eq(&self, other: &Self) -> bool {
        // Compare the backing data and tombstone bookkeeping. `generations`
        // is part of the serialized state and must match bit-for-bit for
        // round-trip tests.
        self.items == other.items
            && self.generations == other.generations
            && self.free_list == other.free_list
            && self.dead_count == other.dead_count
            && self.is_alive == other.is_alive
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::storage::Storage;
    use factory_types::SlotLimitConfigId;

    fn mk() -> Storage {
        Storage::new(4, SlotLimitConfigId(0))
    }

    #[test]
    fn add_assigns_sequential_ids_then_reuses_slots() {
        let mut arr = StorageArrays::new();
        let a = arr.add(mk());
        let b = arr.add(mk());
        let c = arr.add(mk());
        assert_eq!(a, StorageId::new(0));
        assert_eq!(b, StorageId::new(1));
        assert_eq!(c, StorageId::new(2));
        assert_eq!(arr.alive_count(), 3);
        assert_eq!(arr.generation(0).map(u16::from), Some(0));

        assert!(arr.remove(b, None));
        assert_eq!(arr.alive_count(), 2);
        assert_eq!(arr.dead_count(), 1);

        let d = arr.add(mk());
        assert_eq!(d, StorageId::new(1), "should reuse slot 1");
        assert_eq!(
            arr.generation(1).map(u16::from),
            Some(1),
            "reused slot bumps generation sidecar"
        );
        assert_eq!(arr.alive_count(), 3);
    }

    #[test]
    fn is_valid_is_pure_liveness_on_narrow_id() {
        let mut arr = StorageArrays::new();
        let a = arr.add(mk());
        assert!(arr.is_valid(a));

        arr.remove(a, None);
        assert!(!arr.is_valid(a));

        let b = arr.add(mk());
        // Narrow id equality: the reused slot has the same bit pattern as
        // the old one, and `is_valid` cannot tell them apart — that's what
        // `Universe::validate_storage_ref` + the generation sidecar are for.
        assert!(arr.is_valid(b));
        assert_eq!(a, b);
    }

    #[test]
    fn compact_tail_drops_trailing_dead_slots() {
        let mut arr = StorageArrays::new();
        let ids: Vec<_> = (0..10).map(|_| arr.add(mk())).collect();
        assert_eq!(arr.len(), 10);
        for id in ids.iter().skip(5) {
            arr.remove(*id, None);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.alive_count(), 5);
        assert_eq!(arr.dead_count(), 0);
        // Next allocate extends past the old tail (no reuse).
        let new_id = arr.add(mk());
        assert_eq!(new_id, StorageId::new(5));
    }

    #[test]
    fn compact_tail_preserves_interior_holes() {
        let mut arr = StorageArrays::new();
        let ids: Vec<_> = (0..10).map(|_| arr.add(mk())).collect();
        arr.remove(ids[2], None);
        arr.remove(ids[4], None);
        arr.remove(ids[6], None);
        arr.compact_tail();
        // Holes are interior — len unchanged.
        assert_eq!(arr.len(), 10);
        assert_eq!(arr.dead_count(), 3);
    }

    #[test]
    fn min_first_reuse_returns_lowest_freed_slot() {
        let mut arr = StorageArrays::new();
        let ids: Vec<_> = (0..5).map(|_| arr.add(mk())).collect();
        // Remove in reverse so LIFO would return 4 first; min-first returns 1.
        arr.remove(ids[4], None);
        arr.remove(ids[3], None);
        arr.remove(ids[1], None);
        let reused = arr.add(mk());
        assert_eq!(reused, StorageId::new(1));
    }

    #[test]
    fn compact_tail_full_reclaim() {
        let mut arr = StorageArrays::new();
        let ids: Vec<_> = (0..8).map(|_| arr.add(mk())).collect();
        for id in ids {
            arr.remove(id, None);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 0);
        assert_eq!(arr.dead_count(), 0);
        assert!(arr.free_list().is_empty());
    }

    #[test]
    fn remove_drops_slot_heap() {
        // Regression pin: tombstoned slots must release their
        // `Vec<Option<Stack>>` backing buffer so dead slots don't bloat
        // `UniverseSnapshot` or retain heap across the container's lifetime.
        let mut arr = StorageArrays::new();
        let id = arr.add(Storage::new(64, SlotLimitConfigId::default()));
        assert_eq!(arr.items()[id.idx()].capacity(), 64);
        assert!(arr.remove(id, None));
        assert_eq!(
            arr.items()[id.idx()].capacity(),
            0,
            "dead slot must drop its slot buffer"
        );
    }

    #[test]
    fn remove_of_already_dead_slot_is_noop() {
        let mut arr = StorageArrays::new();
        let a = arr.add(mk());
        assert!(arr.remove(a, None));
        assert!(!arr.remove(a, None));
        assert_eq!(arr.dead_count(), 1);
        assert_eq!(arr.free_list(), &BTreeSet::from([0u16]));
    }
}
