use factory_types::DenseId;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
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
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DenseMap<K: DenseId, V> {
    entries: Vec<Option<V>>,
    len: usize,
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

    /// Inserts a value, growing the Vec if needed. Returns the previous value.
    pub fn insert(&mut self, id: K, value: V) -> Option<V> {
        let idx = id.to_index();
        if idx >= self.entries.len() {
            self.entries.resize_with(idx + 1, || None);
        }
        let old = self.entries[idx].replace(value);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    pub fn remove(&mut self, id: K) -> Option<V> {
        let slot = self.entries.get_mut(id.to_index())?;
        let old = slot.take()?;
        self.len -= 1;
        Some(old)
    }

    pub fn entry(&mut self, id: K) -> Entry<'_, V> {
        let idx = id.to_index();
        if idx >= self.entries.len() {
            self.entries.resize_with(idx + 1, || None);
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
        self.entries
            .iter_mut()
            .enumerate()
            .filter_map(|(i, slot)| slot.take().map(|v| (K::from_index(i), v)))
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
