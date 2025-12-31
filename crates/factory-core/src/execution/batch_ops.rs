//! Scalar batch operations for array manipulation.
//!
//! These operations are currently scalar but could be SIMD-optimized later.
//! For the 2x throughput target, scalar implementations are sufficient.
//!
//! True SIMD gather/scatter would require nightly or `std::arch` intrinsics.

use factory_types::Ticks;

/// Batch decrement remaining_ticks_in_cycle for mid-cycle factories.
///
/// # Arguments
/// * `remaining` - Slice of remaining ticks (mutable)
/// * `indices` - Indices into `remaining` to decrement
/// * `tick_progress` - Amount to decrement (typically 1 for satisfaction == 1.0)
pub fn batch_decrement_remaining(remaining: &mut [Ticks], indices: &[usize], tick_progress: Ticks) {
    for &idx in indices {
        if let Some(val) = remaining.get_mut(idx) {
            *val = val.saturating_sub(tick_progress);
        }
    }
}

/// Batch check if values are zero.
///
/// Returns a bitmask where bit N is set if items[N] == 0.
/// Limited to first 64 elements.
pub fn batch_check_zero(items: &[usize]) -> u64 {
    let mut result = 0u64;
    for (i, &count) in items.iter().take(64).enumerate() {
        if count == 0 {
            result |= 1 << i;
        }
    }
    result
}

/// Batch set awake flags.
pub fn batch_set_awake(is_awake: &mut [bool], indices: &[usize]) {
    for &idx in indices {
        if let Some(flag) = is_awake.get_mut(idx) {
            *flag = true;
        }
    }
}

/// Batch clear awake flags.
pub fn batch_clear_awake(is_awake: &mut [bool], indices: &[usize]) {
    for &idx in indices {
        if let Some(flag) = is_awake.get_mut(idx) {
            *flag = false;
        }
    }
}

/// Batch schedule wake times.
pub fn batch_schedule_wake(wake_at_tick: &mut [Option<Ticks>], indices: &[usize], tick: Ticks) {
    for &idx in indices {
        if let Some(slot) = wake_at_tick.get_mut(idx) {
            *slot = Some(tick);
        }
    }
}

/// Batch clear scheduled wakes.
pub fn batch_clear_scheduled_wake(wake_at_tick: &mut [Option<Ticks>], indices: &[usize]) {
    for &idx in indices {
        if let Some(slot) = wake_at_tick.get_mut(idx) {
            *slot = None;
        }
    }
}

/// Batch update last_computed_tick.
pub fn batch_mark_computed(last_computed_tick: &mut [Ticks], indices: &[usize], tick: Ticks) {
    for &idx in indices {
        if let Some(slot) = last_computed_tick.get_mut(idx) {
            *slot = tick;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_decrement_remaining() {
        let mut remaining = vec![10, 5, 100, 0, 50];
        let indices = vec![0, 2, 4];

        batch_decrement_remaining(&mut remaining, &indices, 3);

        assert_eq!(remaining, vec![7, 5, 97, 0, 47]);
    }

    #[test]
    fn test_batch_decrement_saturating() {
        let mut remaining = vec![2, 1, 0];
        let indices = vec![0, 1, 2];

        batch_decrement_remaining(&mut remaining, &indices, 5);

        assert_eq!(remaining, vec![0, 0, 0]); // Saturating subtract
    }

    #[test]
    fn test_batch_check_zero() {
        let counts = vec![0, 5, 0, 10, 0, 0, 1, 0];
        let mask = batch_check_zero(&counts);

        // Bits 0, 2, 4, 5, 7 should be set
        assert_eq!(mask & 1, 1); // bit 0
        assert_eq!(mask & 4, 4); // bit 2
        assert_eq!(mask & 16, 16); // bit 4
        assert_eq!(mask & 32, 32); // bit 5
        assert_eq!(mask & 128, 128); // bit 7
        assert_eq!(mask & 2, 0); // bit 1 not set
    }

    #[test]
    fn test_batch_set_awake() {
        let mut awake = vec![false; 10];
        batch_set_awake(&mut awake, &[1, 3, 5, 9]);

        assert!(!awake[0]);
        assert!(awake[1]);
        assert!(!awake[2]);
        assert!(awake[3]);
        assert!(!awake[4]);
        assert!(awake[5]);
        assert!(awake[9]);
    }

    #[test]
    fn test_batch_clear_awake() {
        let mut awake = vec![true; 10];
        batch_clear_awake(&mut awake, &[0, 2, 4]);

        assert!(!awake[0]);
        assert!(awake[1]);
        assert!(!awake[2]);
        assert!(awake[3]);
        assert!(!awake[4]);
    }

    #[test]
    fn test_batch_schedule_wake() {
        let mut wake_at: Vec<Option<Ticks>> = vec![None; 5];
        batch_schedule_wake(&mut wake_at, &[1, 3], 100);

        assert_eq!(wake_at[0], None);
        assert_eq!(wake_at[1], Some(100));
        assert_eq!(wake_at[2], None);
        assert_eq!(wake_at[3], Some(100));
        assert_eq!(wake_at[4], None);
    }

    #[test]
    fn test_batch_clear_scheduled_wake() {
        let mut wake_at: Vec<Option<Ticks>> = vec![Some(50); 5];
        batch_clear_scheduled_wake(&mut wake_at, &[0, 2, 4]);

        assert_eq!(wake_at[0], None);
        assert_eq!(wake_at[1], Some(50));
        assert_eq!(wake_at[2], None);
        assert_eq!(wake_at[3], Some(50));
        assert_eq!(wake_at[4], None);
    }

    #[test]
    fn test_batch_mark_computed() {
        let mut last_computed = vec![0u64; 5];
        batch_mark_computed(&mut last_computed, &[1, 2, 4], 100);

        assert_eq!(last_computed, vec![0, 100, 100, 0, 100]);
    }
}
