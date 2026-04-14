use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// CSR-style (Compressed Sparse Row) storage replacing `Vec<Vec<T>>`.
///
/// Stores all elements in a single contiguous `data` array with an `offsets`
/// table for O(1) entity slice access. Eliminates per-entity heap allocations
/// and pointer chasing that `Vec<Vec<T>>` incurs on hot paths.
///
/// **Read**: O(1) via `get()` — returns `&[T]` slice directly into `data`.
///
/// **Mutation**: O(N_total) where N_total = total elements across all entities.
/// Mutations shift data and update offsets. This is acceptable because all
/// mutations occur on cold topology-change paths, never during tick execution.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FlatVecMap<T: Copy> {
    /// Length = entity_count + 1. Entity `i`'s data is `data[offsets[i]..offsets[i+1]]`.
    offsets: Vec<u32>,
    /// All elements concatenated contiguously.
    data: Vec<T>,
}

impl<T: Copy> Default for FlatVecMap<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy> FlatVecMap<T> {
    /// Creates an empty map with no entities.
    pub fn new() -> Self {
        Self {
            offsets: vec![0],
            data: Vec::new(),
        }
    }

    /// Returns the number of entity slots (including tombstoned/empty ones).
    #[inline]
    pub fn entity_count(&self) -> usize {
        self.offsets.len() - 1
    }

    /// Returns the `start..end` range in `data` for entity `idx`.
    #[inline]
    fn range(&self, idx: usize) -> (usize, usize) {
        (self.offsets[idx] as usize, self.offsets[idx + 1] as usize)
    }

    /// Returns the slice of elements for entity `idx`.
    ///
    /// Returns `&[]` for out-of-bounds indices or empty entities.
    /// This is the hot-path method — O(1) with no branching beyond bounds check.
    #[inline]
    pub fn get(&self, idx: usize) -> &[T] {
        if idx >= self.entity_count() {
            return &[];
        }
        let (start, end) = self.range(idx);
        &self.data[start..end]
    }

    /// Returns a mutable slice of elements for entity `idx`.
    ///
    /// Returns `&mut []` for out-of-bounds indices or empty entities.
    #[inline]
    pub fn get_mut(&mut self, idx: usize) -> &mut [T] {
        if idx >= self.entity_count() {
            return &mut [];
        }
        let (start, end) = self.range(idx);
        &mut self.data[start..end]
    }

    /// Returns the number of elements for entity `idx`.
    #[inline]
    pub fn entity_len(&self, idx: usize) -> usize {
        if idx >= self.entity_count() {
            return 0;
        }
        (self.offsets[idx + 1] - self.offsets[idx]) as usize
    }

    /// Appends a new entity slot with the given initial data.
    pub fn push_entity(&mut self, items: &[T]) {
        self.data.extend_from_slice(items);
        let new_end = self.data.len();
        debug_assert!(
            new_end <= u32::MAX as usize,
            "FlatVecMap data length {new_end} exceeds u32::MAX"
        );
        self.offsets.push(new_end as u32);
    }

    /// Removes all data for entity `idx`, shifting subsequent data left.
    ///
    /// The entity slot remains (as an empty range) to preserve index stability
    /// for tombstoned SoA arrays. O(N_total) due to data shift.
    pub fn clear_entity(&mut self, idx: usize) {
        if idx >= self.entity_count() {
            return;
        }
        let (start, end) = self.range(idx);
        if start == end {
            return;
        }
        let removed = (end - start) as u32;
        self.data.drain(start..end);
        for o in &mut self.offsets[idx + 1..] {
            debug_assert!(*o >= removed, "FlatVecMap offset underflow in clear_entity");
            *o -= removed;
        }
    }

    /// Replaces all data for entity `idx` with new data.
    ///
    /// O(N_total) due to potential data shift.
    pub fn replace_entity(&mut self, idx: usize, items: &[T]) {
        assert!(
            idx < self.entity_count(),
            "replace_entity: index {idx} out of bounds (entity_count={})",
            self.entity_count()
        );
        let (start, end) = self.range(idx);
        let old_len = end - start;
        let new_len = items.len();

        self.data.splice(start..end, items.iter().copied());

        debug_assert!(
            self.data.len() <= u32::MAX as usize,
            "FlatVecMap data length {} exceeds u32::MAX after replace_entity",
            self.data.len()
        );

        // Adjust subsequent offsets
        if new_len >= old_len {
            let delta = (new_len - old_len) as u32;
            for o in &mut self.offsets[idx + 1..] {
                *o += delta;
            }
        } else {
            let delta = (old_len - new_len) as u32;
            for o in &mut self.offsets[idx + 1..] {
                debug_assert!(*o >= delta, "FlatVecMap offset underflow in replace_entity");
                *o -= delta;
            }
        }
    }

    /// Appends one element to entity `idx`'s slice.
    ///
    /// O(N_total) due to data shift. Intended for infrequent topology changes.
    pub fn push_to_entity(&mut self, idx: usize, value: T) {
        assert!(
            idx < self.entity_count(),
            "push_to_entity: index {idx} out of bounds (entity_count={})",
            self.entity_count()
        );
        let insert_pos = self.offsets[idx + 1] as usize;
        self.data.insert(insert_pos, value);
        debug_assert!(
            self.data.len() <= u32::MAX as usize,
            "FlatVecMap data length {} exceeds u32::MAX after push_to_entity",
            self.data.len()
        );
        for o in &mut self.offsets[idx + 1..] {
            *o += 1;
        }
    }

    /// Inserts an element at position `pos` within entity `idx`'s slice.
    ///
    /// `pos` is relative to the entity's slice (0 = first element).
    /// Panics if `idx` is out of bounds or `pos > entity_len(idx)`.
    ///
    /// O(N_total) due to data shift. Intended for infrequent topology changes.
    pub fn insert_in_entity(&mut self, idx: usize, pos: usize, value: T) {
        assert!(
            idx < self.entity_count(),
            "insert_in_entity: index {idx} out of bounds (entity_count={})",
            self.entity_count()
        );
        let entity_len = self.entity_len(idx);
        assert!(
            pos <= entity_len,
            "insert_in_entity: pos {pos} out of bounds (entity_len={entity_len})",
        );
        let insert_pos = self.offsets[idx] as usize + pos;
        self.data.insert(insert_pos, value);
        debug_assert!(
            self.data.len() <= u32::MAX as usize,
            "FlatVecMap data length {} exceeds u32::MAX after insert_in_entity",
            self.data.len()
        );
        for o in &mut self.offsets[idx + 1..] {
            *o += 1;
        }
    }

    /// Removes the last element from entity `idx`'s slice.
    ///
    /// O(N_total) due to data shift. Intended for infrequent topology changes.
    pub fn pop_from_entity(&mut self, idx: usize) -> Option<T> {
        if idx >= self.entity_count() {
            return None;
        }
        let (start, end) = self.range(idx);
        if start == end {
            return None;
        }
        let value = self.data.remove(end - 1);
        for o in &mut self.offsets[idx + 1..] {
            debug_assert!(*o >= 1, "FlatVecMap offset underflow in pop_from_entity");
            *o -= 1;
        }
        Some(value)
    }

    /// Truncates the map to `new_len` entities, dropping the tail.
    ///
    /// Any element data belonging to entities `>= new_len` is discarded and
    /// the backing storage is shrunk to fit. Used by `compact_tail` on
    /// tombstoned SoA containers to drop trailing dead slots in lockstep
    /// with the container's other parallel columns.
    pub fn truncate_entities(&mut self, new_len: usize) {
        if new_len >= self.entity_count() {
            return;
        }
        let data_end = self.offsets[new_len] as usize;
        self.data.truncate(data_end);
        self.offsets.truncate(new_len + 1);
        self.data.shrink_to_fit();
        self.offsets.shrink_to_fit();
    }

    /// Rebuilds the entire map from an iterator of slices.
    ///
    /// Replaces all existing data. O(N_total).
    pub fn rebuild_from_slices<'a>(&mut self, iter: impl Iterator<Item = &'a [T]>)
    where
        T: 'a,
    {
        self.offsets.clear();
        self.data.clear();
        self.offsets.push(0);
        for slice in iter {
            self.data.extend_from_slice(slice);
            debug_assert!(
                self.data.len() <= u32::MAX as usize,
                "FlatVecMap data length {} exceeds u32::MAX in rebuild_from_slices",
                self.data.len()
            );
            self.offsets.push(self.data.len() as u32);
        }
    }
}

impl<T: Copy + PartialEq> FlatVecMap<T> {
    /// Finds and removes the first occurrence of `value` from entity `idx`'s slice.
    ///
    /// O(N_total) due to data shift. Intended for infrequent topology changes.
    pub fn remove_from_entity(&mut self, idx: usize, value: T) -> Option<T> {
        if idx >= self.entity_count() {
            return None;
        }
        let (start, end) = self.range(idx);
        let pos = self.data[start..end].iter().position(|&v| v == value)?;
        let removed = self.data.remove(start + pos);
        for o in &mut self.offsets[idx + 1..] {
            debug_assert!(*o >= 1, "FlatVecMap offset underflow in remove_from_entity");
            *o -= 1;
        }
        Some(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_and_get_round_trip() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[10u32, 20, 30]);
        map.push_entity(&[40, 50]);
        map.push_entity(&[60]);

        assert_eq!(map.entity_count(), 3);
        assert_eq!(map.get(0), &[10, 20, 30]);
        assert_eq!(map.get(1), &[40, 50]);
        assert_eq!(map.get(2), &[60]);
    }

    #[test]
    fn multi_entity_isolation() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2]);
        map.push_entity(&[3, 4, 5]);
        map.push_entity(&[6]);

        // Modifying entity 1 doesn't affect others
        map.replace_entity(1, &[30, 40, 50, 60]);
        assert_eq!(map.get(0), &[1, 2]);
        assert_eq!(map.get(1), &[30, 40, 50, 60]);
        assert_eq!(map.get(2), &[6]);
    }

    #[test]
    fn clear_entity_and_verify_neighbors() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2, 3]);
        map.push_entity(&[4, 5]);
        map.push_entity(&[6, 7, 8]);

        map.clear_entity(1);

        assert_eq!(map.entity_count(), 3);
        assert_eq!(map.get(0), &[1, 2, 3]);
        assert_eq!(map.get(1), &[] as &[u32]);
        assert_eq!(map.get(2), &[6, 7, 8]);
    }

    #[test]
    fn push_to_entity_and_pop() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32]);
        map.push_entity(&[10]);

        map.push_to_entity(0, 2);
        map.push_to_entity(0, 3);
        assert_eq!(map.get(0), &[1, 2, 3]);
        assert_eq!(map.get(1), &[10]); // neighbor unchanged

        assert_eq!(map.pop_from_entity(0), Some(3));
        assert_eq!(map.get(0), &[1, 2]);
        assert_eq!(map.get(1), &[10]);

        assert_eq!(map.pop_from_entity(0), Some(2));
        assert_eq!(map.pop_from_entity(0), Some(1));
        assert_eq!(map.pop_from_entity(0), None);
        assert_eq!(map.get(0), &[] as &[u32]);
    }

    #[test]
    fn remove_from_entity() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[10u32, 20, 30, 40]);
        map.push_entity(&[50, 60]);

        assert_eq!(map.remove_from_entity(0, 20), Some(20));
        assert_eq!(map.get(0), &[10, 30, 40]);
        assert_eq!(map.get(1), &[50, 60]);

        assert_eq!(map.remove_from_entity(0, 99), None);
        assert_eq!(map.get(0), &[10, 30, 40]);
    }

    #[test]
    fn replace_entity_grow_and_shrink() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2]);
        map.push_entity(&[3]);
        map.push_entity(&[4, 5, 6]);

        // Grow entity 1
        map.replace_entity(1, &[30, 31, 32, 33]);
        assert_eq!(map.get(0), &[1, 2]);
        assert_eq!(map.get(1), &[30, 31, 32, 33]);
        assert_eq!(map.get(2), &[4, 5, 6]);

        // Shrink entity 1
        map.replace_entity(1, &[]);
        assert_eq!(map.get(1), &[] as &[u32]);
        assert_eq!(map.get(0), &[1, 2]);
        assert_eq!(map.get(2), &[4, 5, 6]);
    }

    #[test]
    fn rebuild_from_slices() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2, 3]);

        let slices: Vec<Vec<u32>> = vec![vec![10, 20], vec![], vec![30]];
        map.rebuild_from_slices(slices.iter().map(|v| v.as_slice()));

        assert_eq!(map.entity_count(), 3);
        assert_eq!(map.get(0), &[10, 20]);
        assert_eq!(map.get(1), &[] as &[u32]);
        assert_eq!(map.get(2), &[30]);
    }

    #[test]
    fn out_of_bounds_get_returns_empty() {
        let map: FlatVecMap<u32> = FlatVecMap::new();
        assert_eq!(map.get(0), &[] as &[u32]);
        assert_eq!(map.get(100), &[] as &[u32]);

        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32]);
        assert_eq!(map.get(1), &[] as &[u32]);
        assert_eq!(map.get(usize::MAX), &[] as &[u32]);
    }

    #[test]
    fn tombstone_reuse_push_clear_push() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2, 3]);
        map.push_entity(&[4, 5]);

        // "Tombstone" entity 0
        map.clear_entity(0);
        assert_eq!(map.get(0), &[] as &[u32]);

        // Reuse: push new data into the cleared entity
        map.push_to_entity(0, 10);
        map.push_to_entity(0, 20);
        assert_eq!(map.get(0), &[10, 20]);
        assert_eq!(map.get(1), &[4, 5]);
    }

    #[test]
    fn entity_len() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2, 3]);
        map.push_entity(&[]);
        map.push_entity(&[4]);

        assert_eq!(map.entity_len(0), 3);
        assert_eq!(map.entity_len(1), 0);
        assert_eq!(map.entity_len(2), 1);
        assert_eq!(map.entity_len(99), 0);
    }

    #[test]
    fn empty_map_default() {
        let map: FlatVecMap<u32> = FlatVecMap::default();
        assert_eq!(map.entity_count(), 0);
        assert_eq!(map.get(0), &[] as &[u32]);
    }

    #[test]
    fn get_mut_modifies_in_place() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2, 3]);
        map.push_entity(&[4, 5]);

        let slice = map.get_mut(0);
        slice[1] = 20;
        assert_eq!(map.get(0), &[1, 20, 3]);
        assert_eq!(map.get(1), &[4, 5]);
    }

    #[test]
    fn clone_and_partial_eq() {
        let mut map = FlatVecMap::new();
        map.push_entity(&[1u32, 2]);
        map.push_entity(&[3]);

        let map2 = map.clone();
        assert_eq!(map, map2);

        let mut map3 = map.clone();
        map3.push_to_entity(1, 4);
        assert_ne!(map, map3);
    }
}
