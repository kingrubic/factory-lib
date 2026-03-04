//! Batch operations on scatter-gathered SoA arrays.
//!
//! Provides batch power accounting and wake-time computation for factory
//! simulation. All operations use indexed (scatter-gather) access patterns.

use crate::power::{POWER_SCALE, POWER_SHIFT};

/// Batch power accounting for factories on the same power network.
///
/// For each factory in the batch:
/// 1. Compute work done: `(power_delivered - last_observed[i]) >> POWER_SHIFT`
/// 2. Update remaining: `remaining[i] = remaining[i].saturating_sub(work_done)`
/// 3. Update last_observed: `last_observed[i] = power_delivered`
///
/// # Arguments
/// * `remaining` - Mutable slice of remaining_ticks_in_cycle values
/// * `last_observed` - Mutable slice of last_observed_power values
/// * `indices` - Indices into the arrays (factory indices in this network batch)
/// * `power_delivered` - Uniform power_delivered value for this network
///
/// # Key Insight
/// `power_delivered` is uniform within a network batch.
#[inline]
pub fn batch_power_accounting(
    remaining: &mut [u16],
    last_observed: &mut [u64],
    indices: &[usize],
    power_delivered: u64,
) {
    for &idx in indices {
        debug_assert!(
            idx < remaining.len() && idx < last_observed.len(),
            "index {idx} out of bounds (remaining: {}, last_observed: {})",
            remaining.len(),
            last_observed.len()
        );
        let last = last_observed[idx];
        debug_assert!(
            power_delivered >= last,
            "power_delivered ({power_delivered}) < last_observed ({last}) — \
             cumulative power must be monotonically increasing"
        );
        let power_received = power_delivered - last;
        let work_done = power_received >> POWER_SHIFT;
        remaining[idx] = (remaining[idx] as u64).saturating_sub(work_done) as u16;
        last_observed[idx] = power_delivered;
    }
}

/// Batch compute wake times for mid-cycle factories.
///
/// For each factory in the batch:
/// 1. Read remaining_ticks_in_cycle
/// 2. Compute wake_at_tick = current_tick + remaining (assumes full power)
/// 3. Write wake_at_tick
///
/// # Arguments
/// * `remaining` - Slice of remaining_ticks_in_cycle values (read-only)
/// * `wake_at_tick` - Mutable slice of wake_at_tick values
/// * `indices` - Indices into the arrays (factory indices)
/// * `current_tick` - Current simulation tick
///
/// # Design Note
/// This always schedules wake at `current_tick + remaining`, assuming full power.
/// At partial power, factories will wake early and recalculate. This keeps the
/// path simple (no division) and the early wake cost is acceptable since
/// power fluctuations are relatively rare.
///
/// Factories with remaining == 0 are skipped (they need completing/starting handling).
///
/// # Returns
/// Number of factories that had their wake time updated.
#[inline]
pub fn batch_compute_wake_times(
    remaining: &[u16],
    wake_at_tick: &mut [u32],
    indices: &[usize],
    current_tick: u32,
) -> usize {
    let mut updated = 0;

    for &idx in indices {
        debug_assert!(
            idx < remaining.len() && idx < wake_at_tick.len(),
            "index {idx} out of bounds (remaining: {}, wake_at_tick: {})",
            remaining.len(),
            wake_at_tick.len()
        );

        let rem = remaining[idx];
        if rem == 0 {
            continue;
        }

        wake_at_tick[idx] = current_tick.saturating_add(rem as u32);
        updated += 1;
    }

    updated
}

/// Batch compute wake times with variable satisfaction values.
///
/// Unlike `batch_compute_wake_times` which assumes full power, this function
/// handles arbitrary satisfaction values per factory and computes:
///   expected_ticks = ceil((remaining * POWER_SCALE) / satisfaction)
///   wake_at_tick = current_tick + expected_ticks
///
/// # Arguments
/// * `remaining` - Slice of remaining_ticks_in_cycle values (read-only)
/// * `wake_at_tick` - Mutable slice of wake_at_tick values
/// * `indices` - Indices into the remaining/wake_at_tick arrays
/// * `satisfactions` - Satisfaction values parallel to indices (NOT indexed by indices)
/// * `current_tick` - Current simulation tick
///
/// # Skip conditions
/// - Factories with remaining == 0 are skipped (cycle complete)
/// - Factories with satisfaction == 0 are skipped (no power, will be woken by power event)
///
/// # Returns
/// Number of factories that had their wake time updated.
#[inline]
pub fn batch_compute_wake_times_variable(
    remaining: &[u16],
    wake_at_tick: &mut [u32],
    indices: &[usize],
    satisfactions: &[u64],
    current_tick: u32,
) -> usize {
    debug_assert_eq!(
        indices.len(),
        satisfactions.len(),
        "indices and satisfactions must have same length"
    );

    let mut updated = 0;

    for (i, &idx) in indices.iter().enumerate() {
        debug_assert!(
            idx < remaining.len() && idx < wake_at_tick.len(),
            "index {idx} out of bounds (remaining: {}, wake_at_tick: {})",
            remaining.len(),
            wake_at_tick.len()
        );

        let rem = remaining[idx];
        if rem == 0 {
            continue;
        }

        let sat = satisfactions[i];
        if sat == 0 {
            continue;
        }

        let expected_ticks = if sat >= POWER_SCALE {
            rem as u64
        } else {
            (rem as u64 * POWER_SCALE).div_ceil(sat)
        };

        wake_at_tick[idx] = current_tick.saturating_add(expected_ticks.min(u32::MAX as u64) as u32);
        updated += 1;
    }

    updated
}

#[cfg(test)]
mod tests {
    use super::*;

    // === Tests for batch_power_accounting ===

    #[test]
    fn test_batch_power_accounting_basic() {
        let mut remaining: Vec<u16> = vec![100, 50, 200, 10];
        let mut last_observed: Vec<u64> = vec![0, 0, 5120, 0];
        let indices = vec![0, 1, 2, 3];
        let power_delivered = 10240u64;

        batch_power_accounting(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        assert_eq!(remaining, vec![90, 40, 195, 0]);
        assert_eq!(last_observed, vec![10240, 10240, 10240, 10240]);
    }

    #[test]
    fn test_batch_power_accounting_saturating() {
        let mut remaining: Vec<u16> = vec![5, 3, 1];
        let mut last_observed: Vec<u64> = vec![0, 0, 0];
        let indices = vec![0, 1, 2];
        let power_delivered = 102400u64;

        batch_power_accounting(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        assert_eq!(remaining, vec![0, 0, 0]);
        assert_eq!(last_observed, vec![102400, 102400, 102400]);
    }

    #[test]
    fn test_batch_power_accounting_non_contiguous() {
        let mut remaining: Vec<u16> = vec![100, 200, 300, 400, 500];
        let mut last_observed: Vec<u64> = vec![0, 0, 0, 0, 0];
        let indices = vec![0, 2, 4];
        let power_delivered = 10240u64;

        batch_power_accounting(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        assert_eq!(remaining, vec![90, 200, 290, 400, 490]);
        assert_eq!(last_observed, vec![10240, 0, 10240, 0, 10240]);
    }

    // === Tests for batch_compute_wake_times ===

    const TICK_NEVER: u32 = u32::MAX;

    #[test]
    fn test_batch_compute_wake_times_basic() {
        let remaining: Vec<u16> = vec![10, 5, 0, 20];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        let current_tick = 100u32;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 110);
        assert_eq!(wake_at_tick[1], 105);
        assert_eq!(wake_at_tick[2], TICK_NEVER);
        assert_eq!(wake_at_tick[3], 120);
    }

    #[test]
    fn test_batch_compute_wake_times_non_contiguous() {
        let remaining: Vec<u16> = vec![10, 100, 20, 100, 30];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 5];
        let indices = vec![0, 2, 4];
        let current_tick = 50u32;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 60);
        assert_eq!(wake_at_tick[1], TICK_NEVER);
        assert_eq!(wake_at_tick[2], 70);
        assert_eq!(wake_at_tick[3], TICK_NEVER);
        assert_eq!(wake_at_tick[4], 80);
    }

    #[test]
    fn test_batch_compute_wake_times_skips_completed() {
        let remaining: Vec<u16> = vec![0, 0, 10, 0, 5];
        let mut wake_at_tick: Vec<u32> = vec![50; 5];
        let indices = vec![0, 1, 2, 3, 4];
        let current_tick = 100u32;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], 50);
        assert_eq!(wake_at_tick[1], 50);
        assert_eq!(wake_at_tick[2], 110);
        assert_eq!(wake_at_tick[3], 50);
        assert_eq!(wake_at_tick[4], 105);
    }

    // === Tests for batch_compute_wake_times_variable ===

    #[test]
    fn test_batch_compute_wake_times_variable_full_power() {
        let remaining: Vec<u16> = vec![10, 5, 0, 20];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        let satisfactions: Vec<u64> = vec![1024, 1024, 1024, 1024];
        let current_tick = 100u32;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 110);
        assert_eq!(wake_at_tick[1], 105);
        assert_eq!(wake_at_tick[2], TICK_NEVER);
        assert_eq!(wake_at_tick[3], 120);
    }

    #[test]
    fn test_batch_compute_wake_times_variable_partial_power() {
        let remaining: Vec<u16> = vec![10, 10, 10, 10];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        let satisfactions: Vec<u64> = vec![512, 256, 768, 1024];
        let current_tick = 100u32;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        assert_eq!(updated, 4);
        assert_eq!(wake_at_tick[0], 120); // ceil(10240/512) = 20
        assert_eq!(wake_at_tick[1], 140); // ceil(10240/256) = 40
        assert_eq!(wake_at_tick[2], 114); // ceil(10240/768) = 14
        assert_eq!(wake_at_tick[3], 110); // 10
    }

    #[test]
    fn test_batch_compute_wake_times_variable_zero_satisfaction() {
        let remaining: Vec<u16> = vec![10, 10, 10];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 3];
        let indices = vec![0, 1, 2];
        let satisfactions: Vec<u64> = vec![512, 0, 1024];
        let current_tick = 100u32;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], 120);
        assert_eq!(wake_at_tick[1], TICK_NEVER);
        assert_eq!(wake_at_tick[2], 110);
    }

    #[test]
    fn test_batch_compute_wake_times_variable_mixed_skip() {
        let remaining: Vec<u16> = vec![0, 10, 0, 10, 10];
        let mut wake_at_tick: Vec<u32> = vec![TICK_NEVER; 5];
        let indices = vec![0, 1, 2, 3, 4];
        let satisfactions: Vec<u64> = vec![512, 0, 512, 512, 1024];
        let current_tick = 100u32;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], TICK_NEVER);
        assert_eq!(wake_at_tick[1], TICK_NEVER);
        assert_eq!(wake_at_tick[2], TICK_NEVER);
        assert_eq!(wake_at_tick[3], 120);
        assert_eq!(wake_at_tick[4], 110);
    }
}
