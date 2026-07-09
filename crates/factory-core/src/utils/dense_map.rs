use factory_types::DenseId;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::ops::Index;

/// Dense Vec-backed map for monotonically-allocated ID keys.
///
/// Replaces `HashMap<K, V>` when `K` is a dense integer-based ID type
/// (i.e., IDs are allocated as 0, 1, 2, ... with no gaps under normal use).
/// O(1) get/insert/remove. Iteration skips `None` slots.
///
/// The sentinel value (`K::NONE`, typically `inner::MAX`) must never be
/// inserted — it would require allocating a Vec of `usize::MAX` length.
///
/// # Slot reuse
///
/// [`allocate`](DenseMap::allocate) returns the lowest freed index, falling
/// back to extending `entries`. Combined with [`remove`](DenseMap::remove),
/// this keeps the backing `Vec` bounded under add/remove churn. Min-first
/// placement concentrates live slots at low indices so
/// [`compact_tail`](DenseMap::compact_tail) can reliably reclaim memory.
///
/// Callers that must place a value at an externally-assigned key (client
/// sync, deserialization) should keep using [`insert`](DenseMap::insert); it
/// scrubs the key out of the free list so a later `allocate` can't double-issue.
///
/// # ABA is not protected
///
/// `DenseMap` recycles freed slots via [`allocate`](DenseMap::allocate). It
/// does **not** track generations, so a key that was removed and then reused
/// resolves to the new value with no runtime detection of the stale
/// reference. Callers must guarantee by construction that no cached keys
/// exist at the moment of reuse; if you can't make that guarantee, use a
/// generational SoA container instead (see
/// [`crate::utils::soa_lifecycle`]).
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DenseMap<K: DenseId, V> {
    entries: Vec<Option<V>>,
    len: usize,
    /// Indices of freed slots eligible for reuse by [`allocate`].
    ///
    /// `BTreeSet` because min-first iteration packs allocations toward low
    /// indices (so `compact_tail` is effective), and arbitrary removal
    /// (needed by the `insert` scrub path) is O(log n).
    ///
    /// Invariant: every index is `< entries.len()` and points at a `None`
    /// slot.
    free_list: BTreeSet<usize>,
    #[rkyv(with = rkyv::with::Skip)]
    _marker: PhantomData<K>,
}

impl<K: DenseId, V: PartialEq> PartialEq for DenseMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        let common_len = self.entries.len().min(other.entries.len());
        self.entries[..common_len] == other.entries[..common_len]
            && self.entries[common_len..].iter().all(Option::is_none)
            && other.entries[common_len..].iter().all(Option::is_none)
    }
}

impl<K: DenseId, V> Default for DenseMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: DenseId, V> DenseMap<K, V> {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            len: 0,
            free_list: BTreeSet::new(),
            _marker: PhantomData,
        }
    }

    /// Number of occupied entries.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Total allocated capacity (including None slots).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.entries.len()
    }

    /// Removes all entries from the map.
    pub fn clear(&mut self) {
        for slot in &mut self.entries {
            *slot = None;
        }
        self.len = 0;
        self.free_list.clear();
    }

    /// Inserts `value` at the lowest available index, preferring previously
    /// freed slots over extending `entries`. Returns the assigned key.
    ///
    /// Pair this with [`remove`](Self::remove) to get bounded memory under
    /// add/remove churn. Callers that need to place a value at an
    /// externally-assigned key (client sync, deserialization) should use
    /// [`insert`](Self::insert) instead.
    pub fn allocate(&mut self, value: V) -> K {
        self.allocate_with(|_| value)
    }

    /// Returns the index that the next [`allocate`](Self::allocate) /
    /// [`allocate_with`](Self::allocate_with) would assign, **without
    /// mutating**: the lowest freed index if the free list is non-empty,
    /// else the current `entries` length (the growth slot).
    ///
    /// Callers that must gate against the `K::NONE` sentinel (`inner::MAX`)
    /// before minting a fresh key use this to reject an allocation that
    /// would name the sentinel — the `DenseMap` cannot store `K::NONE`
    /// (it would demand a `usize::MAX`-length Vec). A reused free-list slot
    /// is always `< entries.len()`, so exhaustion can only arrive via the
    /// growth path once `entries.len()` reaches the sentinel index.
    #[inline]
    pub fn peek_next_index(&self) -> usize {
        self.free_list
            .iter()
            .next()
            .copied()
            .unwrap_or(self.entries.len())
    }

    /// Like [`allocate`](Self::allocate), but builds the value from the key it
    /// will be stored under. Use when the stored type needs to know its own
    /// key at construction time (e.g. `World::new(id)`).
    pub fn allocate_with<F: FnOnce(K) -> V>(&mut self, f: F) -> K {
        let idx = if let Some(first) = self.free_list.pop_first() {
            debug_assert!(
                self.entries[first].is_none(),
                "DenseMap free list pointed at an occupied slot {first}"
            );
            first
        } else {
            let i = self.entries.len();
            self.entries.push(None);
            i
        };
        let key = K::from_index(idx);
        self.entries[idx] = Some(f(key));
        self.len += 1;
        key
    }

    /// Truncates trailing `None` slots from the backing storage, reclaiming
    /// memory. Does not renumber or relocate any existing keys.
    ///
    /// Under min-first [`allocate`](Self::allocate), churn naturally migrates
    /// live slots toward low indices, so this reliably reclaims tail memory
    /// in long-running worlds. Caller-driven — the right moment depends on
    /// workload (tick boundary, save time, level teardown, …).
    pub fn compact_tail(&mut self) {
        while matches!(self.entries.last(), Some(None)) {
            self.entries.pop();
        }
        let new_len = self.entries.len();
        self.free_list.retain(|&i| i < new_len);
        self.entries.shrink_to_fit();
    }

    /// Grows the backing storage so that [`capacity`](Self::capacity)`() == n`,
    /// pushing every newly-created trailing index onto the free list (as if the
    /// slot had been allocated then freed). A no-op when `n <= capacity()`
    /// (it never shrinks or renumbers — pair with [`compact_tail`](Self::compact_tail)
    /// to reclaim tail memory).
    ///
    /// Resync / restore installs use this to reconstruct a source map's
    /// **trailing** freed slots: re-inserting the shipped occupied entries into
    /// a fresh map gap-fills *interior* holes via the [`insert`](Self::insert)
    /// past-end path, but a trailing hole left by removing the highest-index
    /// entry has no occupied entry to imply it. Normalizing capacity to the
    /// authoritative sidecar length restores those holes so
    /// [`peek_next_index`](Self::peek_next_index) — hence the next
    /// [`allocate`](Self::allocate) mint — matches the source map on every peer.
    pub fn grow_capacity_to(&mut self, n: usize) {
        while self.entries.len() < n {
            self.free_list.insert(self.entries.len());
            self.entries.push(None);
        }
    }

    #[inline]
    pub fn get(&self, id: K) -> Option<&V> {
        self.entries.get(id.to_index())?.as_ref()
    }

    #[inline]
    pub fn get_mut(&mut self, id: K) -> Option<&mut V> {
        self.entries.get_mut(id.to_index())?.as_mut()
    }

    #[inline]
    pub fn contains_key(&self, id: K) -> bool {
        self.entries.get(id.to_index()).is_some_and(|e| e.is_some())
    }

    /// Inserts a value at an externally-assigned key, growing the Vec if
    /// needed. Returns the previous value.
    ///
    /// Intermediate slots created when growing past `entries.len()` are
    /// pushed onto the free list so a later [`allocate`](Self::allocate) can
    /// reclaim them. If `id` was in the free list (because the slot was
    /// previously freed), it's removed — preventing `allocate` from
    /// double-issuing the same key.
    pub fn insert(&mut self, id: K, value: V) -> Option<V> {
        let idx = id.to_index();
        if idx >= self.entries.len() {
            for hole in self.entries.len()..idx {
                self.free_list.insert(hole);
            }
            self.entries.resize_with(idx + 1, || None);
        } else {
            self.free_list.remove(&idx);
        }
        let old = self.entries[idx].replace(value);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    pub fn remove(&mut self, id: K) -> Option<V> {
        let idx = id.to_index();
        let slot = self.entries.get_mut(idx)?;
        let old = slot.take()?;
        self.len -= 1;
        self.free_list.insert(idx);
        Some(old)
    }

    pub fn entry(&mut self, id: K) -> Entry<'_, V> {
        let idx = id.to_index();
        if idx >= self.entries.len() {
            for hole in self.entries.len()..idx {
                self.free_list.insert(hole);
            }
            self.entries.resize_with(idx + 1, || None);
        } else {
            self.free_list.remove(&idx);
        }
        if self.entries[idx].is_some() {
            Entry::Occupied(OccupiedEntry {
                slot: &mut self.entries[idx],
            })
        } else {
            Entry::Vacant(VacantEntry {
                slot: &mut self.entries[idx],
                len: &mut self.len,
            })
        }
    }

    pub fn retain<F: FnMut(K, &mut V) -> bool>(&mut self, mut f: F) {
        for (i, slot) in self.entries.iter_mut().enumerate() {
            if let Some(v) = slot
                && !f(K::from_index(i), v)
            {
                *slot = None;
                self.len -= 1;
                self.free_list.insert(i);
            }
        }
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        Iter {
            inner: self.entries.iter().enumerate(),
            _marker: PhantomData,
        }
    }

    pub fn iter_mut(&mut self) -> IterMut<'_, K, V> {
        IterMut {
            inner: self.entries.iter_mut().enumerate(),
            _marker: PhantomData,
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = K> + '_ {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| slot.as_ref().map(|_| K::from_index(i)))
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.iter().filter_map(|slot| slot.as_ref())
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.entries.iter_mut().filter_map(|slot| slot.as_mut())
    }

    /// Drains all entries, returning an iterator of (K, V) pairs.
    /// The map is empty after this call.
    pub fn drain(&mut self) -> impl Iterator<Item = (K, V)> + '_ {
        self.len = 0;
        let free_list = &mut self.free_list;
        self.entries
            .iter_mut()
            .enumerate()
            .filter_map(move |(i, slot)| {
                slot.take().map(|v| {
                    free_list.insert(i);
                    (K::from_index(i), v)
                })
            })
    }
}

// ---- Entry API ----

pub enum Entry<'a, V> {
    Occupied(OccupiedEntry<'a, V>),
    Vacant(VacantEntry<'a, V>),
}

pub struct OccupiedEntry<'a, V> {
    slot: &'a mut Option<V>,
}

pub struct VacantEntry<'a, V> {
    slot: &'a mut Option<V>,
    len: &'a mut usize,
}

impl<'a, V> Entry<'a, V> {
    pub fn or_insert(self, default: V) -> &'a mut V {
        match self {
            Entry::Occupied(e) => e.slot.as_mut().unwrap(),
            Entry::Vacant(e) => {
                *e.slot = Some(default);
                *e.len += 1;
                e.slot.as_mut().unwrap()
            }
        }
    }

    pub fn or_insert_with<F: FnOnce() -> V>(self, f: F) -> &'a mut V {
        match self {
            Entry::Occupied(e) => e.slot.as_mut().unwrap(),
            Entry::Vacant(e) => {
                *e.slot = Some(f());
                *e.len += 1;
                e.slot.as_mut().unwrap()
            }
        }
    }

    pub fn or_default(self) -> &'a mut V
    where
        V: Default,
    {
        self.or_insert_with(V::default)
    }

    pub fn and_modify<F: FnOnce(&mut V)>(self, f: F) -> Self {
        match self {
            Entry::Occupied(e) => {
                f(e.slot.as_mut().unwrap());
                Entry::Occupied(e)
            }
            Entry::Vacant(e) => Entry::Vacant(e),
        }
    }
}

// ---- Iterators ----

pub struct Iter<'a, K, V> {
    inner: std::iter::Enumerate<std::slice::Iter<'a, Option<V>>>,
    _marker: PhantomData<K>,
}

impl<'a, K: DenseId, V> Iterator for Iter<'a, K, V> {
    type Item = (K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (i, slot) = self.inner.next()?;
            if let Some(v) = slot {
                return Some((K::from_index(i), v));
            }
        }
    }
}

pub struct IterMut<'a, K, V> {
    inner: std::iter::Enumerate<std::slice::IterMut<'a, Option<V>>>,
    _marker: PhantomData<K>,
}

impl<'a, K: DenseId, V> Iterator for IterMut<'a, K, V> {
    type Item = (K, &'a mut V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (i, slot) = self.inner.next()?;
            if let Some(v) = slot {
                return Some((K::from_index(i), v));
            }
        }
    }
}

impl<'a, K: DenseId, V> IntoIterator for &'a DenseMap<K, V> {
    type Item = (K, &'a V);
    type IntoIter = Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, K: DenseId, V> IntoIterator for &'a mut DenseMap<K, V> {
    type Item = (K, &'a mut V);
    type IntoIter = IterMut<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

impl<K: DenseId, V> Index<K> for DenseMap<K, V> {
    type Output = V;

    #[inline]
    fn index(&self, id: K) -> &V {
        self.entries[id.to_index()]
            .as_ref()
            .expect("no entry for key")
    }
}

impl<K: DenseId, V> FromIterator<(K, V)> for DenseMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        let mut map = Self::new();
        for (k, v) in iter {
            map.insert(k, v);
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::PowerNetworkId;

    #[test]
    fn insert_get_remove() {
        let mut map = DenseMap::new();
        let id0 = PowerNetworkId(0);
        let id1 = PowerNetworkId(1);
        let id5 = PowerNetworkId(5);

        assert!(map.is_empty());
        assert_eq!(map.insert(id0, 100), None);
        assert_eq!(map.insert(id5, 500), None);
        assert_eq!(map.len(), 2);

        assert_eq!(map.get(id0), Some(&100));
        assert_eq!(map.get(id1), None);
        assert_eq!(map.get(id5), Some(&500));

        assert_eq!(map.insert(id0, 101), Some(100));
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(id0), Some(&101));

        assert_eq!(map.remove(id0), Some(101));
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(id0), None);
        assert!(map.contains_key(id5));
    }

    #[test]
    fn entry_api() {
        let mut map: DenseMap<PowerNetworkId, u64> = DenseMap::new();
        let id = PowerNetworkId(3);

        *map.entry(id).or_insert(0) += 10;
        assert_eq!(map.get(id), Some(&10));

        *map.entry(id).or_insert(0) += 5;
        assert_eq!(map.get(id), Some(&15));
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn iteration() {
        let mut map = DenseMap::new();
        map.insert(PowerNetworkId(0), "a");
        map.insert(PowerNetworkId(2), "c");
        map.insert(PowerNetworkId(4), "e");

        let pairs: Vec<_> = map.iter().map(|(k, &v)| (k.0, v)).collect();
        assert_eq!(pairs, vec![(0, "a"), (2, "c"), (4, "e")]);
    }

    #[test]
    fn retain() {
        let mut map = DenseMap::new();
        for i in 0..5 {
            map.insert(PowerNetworkId(i), i as u64 * 10);
        }
        map.retain(|_, v| *v >= 20);
        assert_eq!(map.len(), 3);
        assert_eq!(map.get(PowerNetworkId(0)), None);
        assert_eq!(map.get(PowerNetworkId(1)), None);
        assert_eq!(map.get(PowerNetworkId(2)), Some(&20));
    }

    #[test]
    fn from_iterator() {
        let map: DenseMap<PowerNetworkId, i32> =
            vec![(PowerNetworkId(1), 10), (PowerNetworkId(3), 30)]
                .into_iter()
                .collect();

        assert_eq!(map.len(), 2);
        assert_eq!(map.get(PowerNetworkId(1)), Some(&10));
        assert_eq!(map.get(PowerNetworkId(3)), Some(&30));
    }

    #[test]
    fn drain_empties_map() {
        let mut map = DenseMap::new();
        map.insert(PowerNetworkId(0), 1);
        map.insert(PowerNetworkId(2), 3);

        let drained: Vec<_> = map.drain().collect();
        assert_eq!(drained.len(), 2);
        assert!(map.is_empty());
    }

    #[test]
    fn allocate_sequential_from_empty() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        assert_eq!(map.allocate(10), PowerNetworkId(0));
        assert_eq!(map.allocate(11), PowerNetworkId(1));
        assert_eq!(map.allocate(12), PowerNetworkId(2));
        assert_eq!(map.len(), 3);
        assert_eq!(map.capacity(), 3);
    }

    #[test]
    fn allocate_reuses_freed_slot_min_first() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        let a = map.allocate(100);
        let b = map.allocate(101);
        let c = map.allocate(102);
        assert_eq!((a.0, b.0, c.0), (0, 1, 2));

        assert_eq!(map.remove(b), Some(101));
        assert_eq!(map.allocate(200), PowerNetworkId(1));

        assert_eq!(map.remove(a), Some(100));
        assert_eq!(map.remove(c), Some(102));
        assert_eq!(map.allocate(300), PowerNetworkId(0));
        assert_eq!(map.allocate(301), PowerNetworkId(2));
    }

    #[test]
    fn peek_next_index_tracks_growth_and_reuse() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        // Empty: the next mint grows into slot 0.
        assert_eq!(map.peek_next_index(), 0);
        let a = map.allocate(10);
        let b = map.allocate(11);
        // Both slots occupied, free list empty → next mint is the growth slot.
        assert_eq!(map.peek_next_index(), 2);
        // Free the lower slot → next mint reuses it (lowest-free first).
        map.remove(a);
        assert_eq!(map.peek_next_index(), a.to_index());
        // Reallocating consumes the freed slot; peek returns the growth slot.
        assert_eq!(map.allocate(12), a);
        assert_eq!(map.peek_next_index(), 2);
        let _ = b;
    }

    #[test]
    fn grow_capacity_to_reconstructs_trailing_free_holes() {
        // Mirror a resync/restore install: rebuild {0, 1} into a fresh map
        // (capacity 2, no free holes), then normalize to a source capacity of 4
        // where slots 2 and 3 were freed trailing holes. The next mint must
        // reuse slot 2 (lowest-free), matching the source's `peek_next_index`.
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        map.insert(PowerNetworkId::from_index(0), 10);
        map.insert(PowerNetworkId::from_index(1), 11);
        assert_eq!(map.capacity(), 2);
        assert_eq!(map.peek_next_index(), 2);

        map.grow_capacity_to(4);
        assert_eq!(map.capacity(), 4);
        // The two trailing holes are on the free list, lowest-first.
        assert_eq!(map.peek_next_index(), 2);
        assert_eq!(map.allocate(12).to_index(), 2);
        assert_eq!(map.allocate(13).to_index(), 3);
        // Both trailing holes consumed → next mint grows.
        assert_eq!(map.peek_next_index(), 4);

        // Idempotent / never-shrinks: a target at or below capacity is a no-op.
        map.grow_capacity_to(1);
        assert_eq!(map.capacity(), 4);
        assert_eq!(map.len(), 4);
    }

    #[test]
    fn peek_next_index_reports_the_none_sentinel_when_full() {
        // WorldId is `u16`; `WorldId::NONE == u16::MAX`. Fill every usable
        // slot (indices 0..u16::MAX-1) and confirm `peek_next_index` reports
        // the sentinel index — exactly the boundary `Universe::can_add_world`
        // rejects (#144). Zero-size values keep this cheap.
        let mut map: DenseMap<factory_types::WorldId, ()> = DenseMap::new();
        for _ in 0..(u16::MAX as usize) {
            map.allocate(());
        }
        assert_eq!(map.len(), u16::MAX as usize);
        assert_eq!(map.peek_next_index(), u16::MAX as usize);
    }

    #[test]
    fn churn_bounds_entries_capacity() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        let mut ids = Vec::with_capacity(1000);
        for i in 0..1000 {
            ids.push(map.allocate(i));
        }
        assert_eq!(map.capacity(), 1000);
        for id in ids.drain(..) {
            map.remove(id);
        }
        for i in 0..1000 {
            map.allocate(i + 10_000);
        }
        assert_eq!(map.capacity(), 1000);
        assert_eq!(map.len(), 1000);
    }

    #[test]
    fn insert_past_end_gap_fills_free_list() {
        let mut map: DenseMap<PowerNetworkId, &str> = DenseMap::new();
        map.insert(PowerNetworkId(5), "e");
        // Slots 0..=4 should now be reachable via allocate in order.
        let first = map.allocate("0");
        let second = map.allocate("1");
        let third = map.allocate("2");
        let fourth = map.allocate("3");
        let fifth = map.allocate("4");
        assert_eq!(
            (first.0, second.0, third.0, fourth.0, fifth.0),
            (0, 1, 2, 3, 4)
        );
        // Next allocate extends past the last inserted slot.
        assert_eq!(map.allocate("6").0, 6);
    }

    #[test]
    fn insert_scrubs_free_list() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        map.allocate(0);
        map.allocate(1);
        map.allocate(2);
        map.remove(PowerNetworkId(1));
        // Re-insert at id 1 directly; a subsequent allocate must NOT return 1.
        map.insert(PowerNetworkId(1), 99);
        let next = map.allocate(500);
        assert_ne!(next, PowerNetworkId(1));
        assert_eq!(next, PowerNetworkId(3));
    }

    #[test]
    fn compact_tail_drops_trailing_none() {
        let mut map: DenseMap<PowerNetworkId, u32> = DenseMap::new();
        for i in 0..10 {
            map.allocate(i);
        }
        assert_eq!(map.capacity(), 10);
        for i in 5..10 {
            map.remove(PowerNetworkId(i));
        }
        map.compact_tail();
        assert_eq!(map.capacity(), 5);
        assert_eq!(map.len(), 5);
        // Next allocate extends to index 5, not 10.
        assert_eq!(map.allocate(999), PowerNetworkId(5));
    }

    #[test]
    fn rkyv_roundtrip_preserves_allocation_sequence() {
        let mut map: DenseMap<PowerNetworkId, u64> = DenseMap::new();
        map.allocate(10);
        map.allocate(20);
        map.allocate(30);
        map.allocate(40);
        map.remove(PowerNetworkId(1));
        map.remove(PowerNetworkId(2));

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&map).unwrap();
        let mut restored: DenseMap<PowerNetworkId, u64> =
            rkyv::from_bytes::<DenseMap<PowerNetworkId, u64>, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(restored, map);
        let next_on_orig = map.allocate(100);
        let next_on_restored = restored.allocate(100);
        assert_eq!(next_on_orig, next_on_restored);
        assert_eq!(next_on_orig, PowerNetworkId(1));
    }

    #[test]
    fn rkyv_roundtrip() {
        let mut map = DenseMap::new();
        map.insert(PowerNetworkId(0), 42u64);
        map.insert(PowerNetworkId(3), 99u64);

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&map).unwrap();
        let restored: DenseMap<PowerNetworkId, u64> =
            rkyv::from_bytes::<DenseMap<PowerNetworkId, u64>, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(restored.len(), 2);
        assert_eq!(restored.get(PowerNetworkId(0)), Some(&42));
        assert_eq!(restored.get(PowerNetworkId(3)), Some(&99));
    }
}
