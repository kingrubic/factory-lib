//! Timing wheel for O(k) scheduled wake management.
//!
//! This module is preserved for potential future use. The wake wheel provides
//! efficient per-tick wake scanning when there are many factories.
//!
//! **Status**: Currently unused - FactoryArrays uses scan-based wake detection
//! to enable vectorized wake scheduling. The wake wheel may be re-enabled
//! if profiling shows scan overhead is significant at very large factory counts.

use factory_types::{FactoryId, Ticks};

/// Number of buckets in the timing wheel. Must be a power of 2.
pub const WHEEL_SIZE: usize = 256;
/// Mask for fast modulo: tick & WHEEL_MASK == tick % WHEEL_SIZE
pub const WHEEL_MASK: usize = WHEEL_SIZE - 1;

/// Timing wheel for O(1) scheduled wake management.
///
/// Bucket index = tick & WHEEL_MASK.
/// Stores (absolute_tick, id) to handle far-future wakes beyond wheel size.
///
/// All wakes go through this wheel - event wakes are timed wakes for `now + 1`.
/// The SoA `wake_at_tick` field remains the source of truth; the wheel is a
/// secondary index for efficient per-tick scanning.
#[derive(Debug, Clone, PartialEq)]
pub struct WakeWheel {
    buckets: Box<[Vec<(Ticks, FactoryId)>; WHEEL_SIZE]>,
}

impl Default for WakeWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl WakeWheel {
    /// Creates a new empty wake wheel.
    pub fn new() -> Self {
        // Initialize with empty vectors
        let buckets: Vec<Vec<(Ticks, FactoryId)>> = (0..WHEEL_SIZE).map(|_| Vec::new()).collect();
        Self {
            buckets: buckets.try_into().unwrap_or_else(|_| {
                // Fallback: create boxed array manually
                Box::new(std::array::from_fn(|_| Vec::new()))
            }),
        }
    }

    /// Inserts a wake entry for the given tick and factory.
    /// O(1) - just pushes to the appropriate bucket.
    #[inline]
    pub fn insert(&mut self, tick: Ticks, id: FactoryId) {
        let idx = (tick as usize) & WHEEL_MASK;
        self.buckets[idx].push((tick, id));
    }

    /// Processes a bucket for the given tick.
    ///
    /// Returns entries where `stored_tick <= now` (due entries).
    /// Entries where `stored_tick > now` (far-future) are kept in the bucket.
    ///
    /// The caller should filter the returned entries against the SoA
    /// `wake_at_tick` field to handle stale/cancelled wakes.
    pub fn process_bucket(&mut self, now: Ticks) -> Vec<(Ticks, FactoryId)> {
        let idx = (now as usize) & WHEEL_MASK;
        let bucket = std::mem::take(&mut self.buckets[idx]);

        // Partition: due entries vs far-future entries
        let (due, keep): (Vec<_>, Vec<_>) = bucket.into_iter().partition(|(tick, _)| *tick <= now);

        // Re-store far-future entries
        self.buckets[idx] = keep;

        due
    }

    /// Returns the number of entries across all buckets (for debugging/metrics).
    pub fn total_entries(&self) -> usize {
        self.buckets.iter().map(|b| b.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_wheel_basic_timed_wake() {
        let mut wheel = WakeWheel::new();
        let fid = FactoryId::new(0, 0);

        wheel.insert(100, fid);

        // Process before due time - should return nothing
        let due = wheel.process_bucket(99);
        assert!(due.is_empty());

        // Process at due time - should return the entry
        let due = wheel.process_bucket(100);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], (100, fid));
    }

    #[test]
    fn wake_wheel_far_future_wake() {
        let mut wheel = WakeWheel::new();
        let fid = FactoryId::new(0, 0);

        // Schedule for tick 1000 - this will hash to bucket 1000 & 255 = 232
        wheel.insert(1000, fid);

        // Process at tick 232 (same bucket) - should NOT return entry (far future)
        let due = wheel.process_bucket(232);
        assert!(due.is_empty());

        // Process at tick 1000 - should return entry
        let due = wheel.process_bucket(1000);
        assert_eq!(due.len(), 1);
    }

    #[test]
    fn wake_wheel_bucket_collision() {
        let mut wheel = WakeWheel::new();
        let fid1 = FactoryId::new(0, 0);
        let fid2 = FactoryId::new(1, 0);

        // Both hash to same bucket (256 apart)
        wheel.insert(100, fid1);
        wheel.insert(100 + WHEEL_SIZE as u64, fid2);

        // Process at 100 - should only return fid1
        let due = wheel.process_bucket(100);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].1, fid1);

        // Process at 100 + WHEEL_SIZE - should return fid2
        let due = wheel.process_bucket(100 + WHEEL_SIZE as u64);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].1, fid2);
    }
}
