//! Packed bitmap for cache-efficient bit operations.
//!
//! Uses `Vec<u64>` instead of `Vec<bool>` for:
//! - 8x memory reduction (1 bit vs 1 byte per entry)
//! - Fast clearing via memset (single cache line per 512 bits)
//! - Fast population count via `count_ones()` intrinsics
//! - Efficient iteration using trailing zeros

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Packed bitmap for O(1) bit operations and cache-efficient clearing.
///
/// Uses `Vec<u64>` instead of `Vec<bool>` for:
/// - 8x memory reduction (1 bit vs 1 byte per component)
/// - Fast clearing via `memset` (single cache line touch per 512 bits)
/// - Fast population count via `popcount` intrinsics
#[derive(Debug, Clone, Default, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PackedBitmap {
    data: Vec<u64>,
    len: usize,
}

impl PackedBitmap {
    /// Creates a new packed bitmap with all bits cleared.
    pub fn new(len: usize) -> Self {
        let words = len.div_ceil(64);
        Self {
            data: vec![0; words],
            len,
        }
    }

    /// Returns the number of bits in the bitmap.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true if the bitmap is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Sets a bit at the given index.
    #[inline]
    pub fn set(&mut self, idx: usize) {
        debug_assert!(
            idx < self.len,
            "index {} out of bounds (len {})",
            idx,
            self.len
        );
        self.data[idx / 64] |= 1 << (idx % 64);
    }

    /// Auto-resize then set a bit. Used by tracking bitmaps whose underlying
    /// arena length can grow between `prepare_sync_bitmaps()` calls (e.g.
    /// freshly-added entities tombstoned in the same batch). Out-of-bounds
    /// indices past `arena_len` are silently ignored in release builds —
    /// defensive against callers passing stale ids — but `--features
    /// sanity-check` promotes this to a `debug_assert!` so stale-id callers
    /// surface immediately rather than silently dropping the cache signal.
    #[inline]
    pub fn set_with_grow(&mut self, arena_len: usize, idx: usize) {
        debug_assert!(
            idx < arena_len,
            "set_with_grow: idx {} out of bounds (arena_len {})",
            idx,
            arena_len
        );
        if self.len < arena_len {
            self.resize(arena_len);
        }
        if idx < self.len {
            self.set(idx);
        }
    }

    /// Clears a bit at the given index.
    #[inline]
    pub fn clear_bit(&mut self, idx: usize) {
        debug_assert!(
            idx < self.len,
            "index {} out of bounds (len {})",
            idx,
            self.len
        );
        self.data[idx / 64] &= !(1 << (idx % 64));
    }

    /// Gets the value of a bit at the given index.
    #[inline]
    pub fn get(&self, idx: usize) -> bool {
        debug_assert!(
            idx < self.len,
            "index {} out of bounds (len {})",
            idx,
            self.len
        );
        (self.data[idx / 64] >> (idx % 64)) & 1 != 0
    }

    /// Clears all bits (fast memset operation).
    ///
    /// Short-circuits when the bitmap is already empty — `any()` is a
    /// branchy walk of `self.data` looking for any non-zero word, which
    /// is bandwidth-equivalent to the memset but breaks out at the first
    /// hit. Server-style workloads where dirty bitmaps stay near-empty
    /// most ticks save the full memset; populated bitmaps see one extra
    /// branch before paying the same memset cost as before.
    #[inline]
    pub fn clear(&mut self) {
        if !self.any() {
            return;
        }
        // This compiles to a single memset - much faster than Vec<bool>.fill(false)
        for word in &mut self.data {
            *word = 0;
        }
    }

    /// Batch set multiple bits.
    pub fn batch_set(&mut self, indices: &[usize]) {
        for &idx in indices {
            if idx < self.len {
                self.data[idx / 64] |= 1 << (idx % 64);
            }
        }
    }

    /// Count set bits (popcount) - useful for metrics.
    pub fn count_ones(&self) -> usize {
        self.data.iter().map(|&w| w.count_ones() as usize).sum()
    }

    /// Returns true if any bits are set.
    pub fn any(&self) -> bool {
        self.data.iter().any(|&w| w != 0)
    }

    /// Resizes the bitmap to the given length, preserving existing bits.
    /// New bits are initialized to false.
    ///
    /// Short-circuits when `new_len == self.len` — the steady-state case
    /// for tracking bitmaps after the first tick where the underlying
    /// arena hasn't grown. Saves the `Vec::resize` call + the trailing-bit
    /// mask on every per-tick `prepare_sync_bitmaps` invocation.
    pub fn resize(&mut self, new_len: usize) {
        if new_len == self.len {
            return;
        }
        let new_words = new_len.div_ceil(64);
        self.data.resize(new_words, 0);
        self.len = new_len;

        // Clear any bits beyond the new length in the last word
        if new_len > 0 {
            let last_word_idx = (new_len - 1) / 64;
            let valid_bits = new_len % 64;
            if valid_bits != 0 {
                // Mask to keep only valid bits
                let mask = (1u64 << valid_bits) - 1;
                self.data[last_word_idx] &= mask;
            }
        }
    }

    /// Clears the bitmap and resizes it to the given length.
    pub fn clear_and_resize(&mut self, new_len: usize) {
        let new_words = new_len.div_ceil(64);
        self.data.clear();
        self.data.resize(new_words, 0);
        self.len = new_len;
    }

    /// Iterate over set bit indices.
    pub fn iter_set_bits(&self) -> impl Iterator<Item = usize> + '_ {
        let len = self.len;
        self.data
            .iter()
            .enumerate()
            .flat_map(move |(word_idx, &word)| {
                // Use trailing zeros to find set bits efficiently
                let mut remaining = word;
                let base = word_idx * 64;
                std::iter::from_fn(move || {
                    if remaining == 0 {
                        return None;
                    }
                    let bit = remaining.trailing_zeros() as usize;
                    remaining &= remaining - 1; // Clear lowest set bit
                    let idx = base + bit;
                    if idx < len { Some(idx) } else { None }
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_packed_bitmap_new() {
        let bm = PackedBitmap::new(100);
        assert_eq!(bm.len(), 100);
        assert!(!bm.any());
        assert_eq!(bm.count_ones(), 0);
    }

    #[test]
    fn test_packed_bitmap_set_get() {
        let mut bm = PackedBitmap::new(100);

        // Set some bits
        bm.set(0);
        bm.set(63);
        bm.set(64);
        bm.set(99);

        // Check they're set
        assert!(bm.get(0));
        assert!(bm.get(63));
        assert!(bm.get(64));
        assert!(bm.get(99));

        // Check others are not set
        assert!(!bm.get(1));
        assert!(!bm.get(62));
        assert!(!bm.get(65));
        assert!(!bm.get(98));

        assert_eq!(bm.count_ones(), 4);
    }

    #[test]
    fn test_packed_bitmap_clear_bit() {
        let mut bm = PackedBitmap::new(100);

        bm.set(50);
        assert!(bm.get(50));

        bm.clear_bit(50);
        assert!(!bm.get(50));
    }

    #[test]
    fn test_packed_bitmap_clear() {
        let mut bm = PackedBitmap::new(100);

        for i in 0..100 {
            bm.set(i);
        }
        assert_eq!(bm.count_ones(), 100);

        bm.clear();
        assert_eq!(bm.count_ones(), 0);
        assert!(!bm.any());
    }

    #[test]
    fn test_packed_bitmap_batch_set() {
        let mut bm = PackedBitmap::new(100);

        bm.batch_set(&[0, 10, 20, 30, 99]);
        assert!(bm.get(0));
        assert!(bm.get(10));
        assert!(bm.get(20));
        assert!(bm.get(30));
        assert!(bm.get(99));
        assert!(!bm.get(1));
        assert_eq!(bm.count_ones(), 5);
    }

    #[test]
    fn test_packed_bitmap_resize() {
        let mut bm = PackedBitmap::new(50);
        bm.set(49);

        // Grow
        bm.resize(100);
        assert_eq!(bm.len(), 100);
        assert!(bm.get(49)); // Original bit preserved

        // Shrink
        bm.resize(30);
        assert_eq!(bm.len(), 30);
    }

    #[test]
    fn test_packed_bitmap_clear_and_resize() {
        let mut bm = PackedBitmap::new(50);
        bm.set(49);

        bm.clear_and_resize(100);
        assert_eq!(bm.len(), 100);
        assert_eq!(bm.count_ones(), 0);
    }

    #[test]
    fn test_packed_bitmap_iter_set_bits() {
        let mut bm = PackedBitmap::new(200);

        let indices = vec![0, 1, 63, 64, 127, 128, 199];
        for &i in &indices {
            bm.set(i);
        }

        let collected: Vec<usize> = bm.iter_set_bits().collect();
        assert_eq!(collected, indices);
    }

    #[test]
    fn test_packed_bitmap_iter_set_bits_empty() {
        let bm = PackedBitmap::new(100);
        let collected: Vec<usize> = bm.iter_set_bits().collect();
        assert!(collected.is_empty());
    }

    #[test]
    fn test_packed_bitmap_word_boundary() {
        // Test around 64-bit word boundaries
        let mut bm = PackedBitmap::new(128);

        bm.set(63);
        bm.set(64);

        assert!(bm.get(63));
        assert!(bm.get(64));
        assert!(!bm.get(62));
        assert!(!bm.get(65));
    }
}
