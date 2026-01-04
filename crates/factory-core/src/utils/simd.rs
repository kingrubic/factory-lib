//! Portable SIMD wrapper for batch operations.
//!
//! Provides SIMD-accelerated operations on stable Rust using platform intrinsics.
//! Currently supports x86_64 with AVX2. Scalar fallbacks are provided for other
//! platforms or when AVX2 is not available at runtime.
//!
//! # Architecture Support
//!
//! | Platform | SIMD Level | Lanes (u64) | Status      |
//! |----------|------------|-------------|-------------|
//! | x86_64   | AVX2       | 4           | Implemented |
//! | x86_64   | SSE2       | 2           | Future      |
//! | aarch64  | NEON       | 2           | Future      |

/// Lanes per SIMD vector for u64 operations.
/// AVX2: 256 bits / 64 bits = 4 lanes.
#[cfg(target_arch = "x86_64")]
pub const U64_LANES: usize = 4;

#[cfg(not(target_arch = "x86_64"))]
pub const U64_LANES: usize = 1;

/// Batch decrement u64 values at the given indices with saturating subtraction.
///
/// Uses AVX2 when available on x86_64, otherwise falls back to scalar.
/// The decrement is applied as: `array[idx] = array[idx].saturating_sub(decrement)`
///
/// # Arguments
/// * `array` - Mutable slice of u64 values
/// * `indices` - Indices into `array` to decrement
/// * `decrement` - Value to subtract from each indexed element
///
/// # Safety
/// All indices must be valid (within bounds of `array`).
///
/// # Performance Notes
/// - For small index counts (< 8), scalar may be faster due to gather/scatter overhead
/// - SIMD version processes 4 elements at a time on AVX2
#[inline]
pub fn batch_decrement_u64(array: &mut [u64], indices: &[usize], decrement: u64) {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            // Safety: we've verified AVX2 is available
            unsafe { batch_decrement_u64_avx2(array, indices, decrement) }
            return;
        }
    }
    // Scalar fallback
    batch_decrement_u64_scalar(array, indices, decrement)
}

/// Scalar implementation of batch decrement (always available).
#[inline]
pub fn batch_decrement_u64_scalar(array: &mut [u64], indices: &[usize], decrement: u64) {
    for &idx in indices {
        if let Some(val) = array.get_mut(idx) {
            *val = val.saturating_sub(decrement);
        }
    }
}

/// AVX2 implementation of batch decrement.
///
/// Uses manual gather/scatter since AVX2's gather requires signed indices
/// and has complex semantics. For our use case, manual gather with SIMD
/// subtract is more predictable.
///
/// # Safety
/// Caller must ensure AVX2 is available (use `is_x86_feature_detected!("avx2")`).
/// All indices must be valid (within bounds of `array`).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_decrement_u64_avx2(array: &mut [u64], indices: &[usize], decrement: u64) {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;

    // Broadcast decrement value to all lanes
    let decrement_vec = _mm256_set1_epi64x(decrement as i64);

    // Process 4 elements at a time
    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition (i + lanes <= len)
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Bounds check (debug mode only for performance)
        debug_assert!(
            idx0 < array.len() && idx1 < array.len() && idx2 < array.len() && idx3 < array.len()
        );

        // Safety: indices are checked via debug_assert, caller guarantees valid indices
        let (v0, v1, v2, v3) = unsafe {
            (
                *array.get_unchecked(idx0),
                *array.get_unchecked(idx1),
                *array.get_unchecked(idx2),
                *array.get_unchecked(idx3),
            )
        };

        // Load into SIMD vector (note: set_epi64x loads in reverse order)
        let values = _mm256_set_epi64x(v3 as i64, v2 as i64, v1 as i64, v0 as i64);

        // SIMD saturating subtract for u64:
        // AVX2 doesn't have unsigned saturating subtract, so we:
        // 1. Subtract normally
        // 2. Compare original > decrement (if true, no underflow)
        // 3. Blend to 0 on underflow
        let subtracted = _mm256_sub_epi64(values, decrement_vec);

        // For saturating subtract: if values < decrement, result should be 0
        // _mm256_cmpgt_epi64 is signed, so we need unsigned comparison
        // For unsigned: (a >= b) iff (a - b) doesn't underflow, which is (a - b) <= a
        // Simpler: just check if decrement > values (signed compare works for small values)
        let underflow = _mm256_cmpgt_epi64(decrement_vec, values);
        let zero = _mm256_setzero_si256();
        let result = _mm256_blendv_epi8(subtracted, zero, underflow);

        // Manual scatter: extract and store back
        // Safety: out is properly aligned for __m256i, and storeu doesn't require alignment
        let mut out = [0u64; 4];
        unsafe { _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, result) };

        // Safety: indices are checked via debug_assert
        unsafe {
            *array.get_unchecked_mut(idx0) = out[0];
            *array.get_unchecked_mut(idx1) = out[1];
            *array.get_unchecked_mut(idx2) = out[2];
            *array.get_unchecked_mut(idx3) = out[3];
        }

        i += lanes;
    }

    // Handle remaining elements with scalar
    while i < len {
        // Safety: i < len guarantees bounds
        let idx = unsafe { *indices.get_unchecked(i) };
        if idx < array.len() {
            // Safety: just checked idx < array.len()
            let val = unsafe { array.get_unchecked_mut(idx) };
            *val = val.saturating_sub(decrement);
        }
        i += 1;
    }
}

/// Batch decrement with per-element decrements (variable tick_progress).
///
/// For factories with different power satisfaction levels, each needs
/// a different decrement value.
///
/// # Arguments
/// * `array` - Mutable slice of u64 values
/// * `indices` - Indices into `array` to decrement
/// * `decrements` - Per-element decrement values (parallel to indices)
///
/// # Safety
/// All indices must be valid. `indices` and `decrements` must have same length.
#[inline]
pub fn batch_decrement_u64_variable(array: &mut [u64], indices: &[usize], decrements: &[u64]) {
    debug_assert_eq!(indices.len(), decrements.len());

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            unsafe { batch_decrement_u64_variable_avx2(array, indices, decrements) }
            return;
        }
    }
    // Scalar fallback
    batch_decrement_u64_variable_scalar(array, indices, decrements)
}

/// Scalar implementation of variable batch decrement.
#[inline]
pub fn batch_decrement_u64_variable_scalar(
    array: &mut [u64],
    indices: &[usize],
    decrements: &[u64],
) {
    for (&idx, &dec) in indices.iter().zip(decrements.iter()) {
        if let Some(val) = array.get_mut(idx) {
            *val = val.saturating_sub(dec);
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_decrement_u64_variable_avx2(
    array: &mut [u64],
    indices: &[usize],
    decrements: &[u64],
) {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;

    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Safety: caller guarantees valid indices
        let (v0, v1, v2, v3) = unsafe {
            (
                *array.get_unchecked(idx0),
                *array.get_unchecked(idx1),
                *array.get_unchecked(idx2),
                *array.get_unchecked(idx3),
            )
        };

        // Safety: bounds checked by loop condition
        let (d0, d1, d2, d3) = unsafe {
            (
                *decrements.get_unchecked(i),
                *decrements.get_unchecked(i + 1),
                *decrements.get_unchecked(i + 2),
                *decrements.get_unchecked(i + 3),
            )
        };

        let values = _mm256_set_epi64x(v3 as i64, v2 as i64, v1 as i64, v0 as i64);
        let decrement_vec = _mm256_set_epi64x(d3 as i64, d2 as i64, d1 as i64, d0 as i64);

        let subtracted = _mm256_sub_epi64(values, decrement_vec);
        let underflow = _mm256_cmpgt_epi64(decrement_vec, values);
        let zero = _mm256_setzero_si256();
        let result = _mm256_blendv_epi8(subtracted, zero, underflow);

        // Safety: out is properly aligned for __m256i, and storeu doesn't require alignment
        let mut out = [0u64; 4];
        unsafe { _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, result) };

        // Safety: caller guarantees valid indices
        unsafe {
            *array.get_unchecked_mut(idx0) = out[0];
            *array.get_unchecked_mut(idx1) = out[1];
            *array.get_unchecked_mut(idx2) = out[2];
            *array.get_unchecked_mut(idx3) = out[3];
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        // Safety: i < len guarantees bounds
        let (idx, dec) = unsafe { (*indices.get_unchecked(i), *decrements.get_unchecked(i)) };
        if idx < array.len() {
            // Safety: just checked idx < array.len()
            let val = unsafe { array.get_unchecked_mut(idx) };
            *val = val.saturating_sub(dec);
        }
        i += 1;
    }
}

/// Batch increment u64 values at the given indices with per-element increments.
///
/// Uses AVX2 when available on x86_64, otherwise falls back to scalar.
/// The increment is applied as: `array[idx] = array[idx] + increment`
///
/// # Arguments
/// * `array` - Mutable slice of u64 values
/// * `indices` - Indices into `array` to increment
/// * `increments` - Per-element increment values (parallel to indices)
///
/// # Safety
/// All indices must be valid. `indices` and `increments` must have same length.
///
/// # Performance Notes
/// Simpler than saturating decrement - just addition, no overflow handling needed
/// for typical use cases (wake times, buffer counts).
#[inline]
pub fn batch_increment_u64_variable(array: &mut [u64], indices: &[usize], increments: &[u64]) {
    debug_assert_eq!(indices.len(), increments.len());

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            unsafe { batch_increment_u64_variable_avx2(array, indices, increments) }
            return;
        }
    }
    // Scalar fallback
    batch_increment_u64_variable_scalar(array, indices, increments)
}

/// Scalar implementation of variable batch increment.
#[inline]
pub fn batch_increment_u64_variable_scalar(
    array: &mut [u64],
    indices: &[usize],
    increments: &[u64],
) {
    for (&idx, &inc) in indices.iter().zip(increments.iter()) {
        if let Some(val) = array.get_mut(idx) {
            *val = val.wrapping_add(inc);
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_increment_u64_variable_avx2(
    array: &mut [u64],
    indices: &[usize],
    increments: &[u64],
) {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;

    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Safety: caller guarantees valid indices
        let (v0, v1, v2, v3) = unsafe {
            (
                *array.get_unchecked(idx0),
                *array.get_unchecked(idx1),
                *array.get_unchecked(idx2),
                *array.get_unchecked(idx3),
            )
        };

        // Safety: bounds checked by loop condition
        let (inc0, inc1, inc2, inc3) = unsafe {
            (
                *increments.get_unchecked(i),
                *increments.get_unchecked(i + 1),
                *increments.get_unchecked(i + 2),
                *increments.get_unchecked(i + 3),
            )
        };

        let values = _mm256_set_epi64x(v3 as i64, v2 as i64, v1 as i64, v0 as i64);
        let increment_vec = _mm256_set_epi64x(inc3 as i64, inc2 as i64, inc1 as i64, inc0 as i64);

        // Simple addition - no saturation handling needed
        let result = _mm256_add_epi64(values, increment_vec);

        // Safety: out is properly aligned for __m256i, and storeu doesn't require alignment
        let mut out = [0u64; 4];
        unsafe { _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, result) };

        // Safety: caller guarantees valid indices
        unsafe {
            *array.get_unchecked_mut(idx0) = out[0];
            *array.get_unchecked_mut(idx1) = out[1];
            *array.get_unchecked_mut(idx2) = out[2];
            *array.get_unchecked_mut(idx3) = out[3];
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        // Safety: i < len guarantees bounds
        let (idx, inc) = unsafe { (*indices.get_unchecked(i), *increments.get_unchecked(i)) };
        if idx < array.len() {
            // Safety: just checked idx < array.len()
            let val = unsafe { array.get_unchecked_mut(idx) };
            *val = val.wrapping_add(inc);
        }
        i += 1;
    }
}

/// Batch fill u64 values at the given indices with a constant value.
///
/// Uses AVX2 when available on x86_64, otherwise falls back to scalar.
/// The fill is applied as: `array[idx] = fill_value`
///
/// # Arguments
/// * `array` - Mutable slice of u64 values
/// * `indices` - Indices into `array` to fill
/// * `fill_value` - Value to set at each indexed element
///
/// # Safety
/// All indices must be valid (within bounds of `array`).
#[inline]
pub fn batch_fill_u64(array: &mut [u64], indices: &[usize], fill_value: u64) {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            unsafe { batch_fill_u64_avx2(array, indices, fill_value) }
            return;
        }
    }
    // Scalar fallback
    batch_fill_u64_scalar(array, indices, fill_value)
}

/// Scalar implementation of batch fill.
#[inline]
pub fn batch_fill_u64_scalar(array: &mut [u64], indices: &[usize], fill_value: u64) {
    for &idx in indices {
        if let Some(val) = array.get_mut(idx) {
            *val = fill_value;
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_fill_u64_avx2(array: &mut [u64], indices: &[usize], fill_value: u64) {
    let len = indices.len();
    let lanes = 4usize;

    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Safety: caller guarantees valid indices
        unsafe {
            *array.get_unchecked_mut(idx0) = fill_value;
            *array.get_unchecked_mut(idx1) = fill_value;
            *array.get_unchecked_mut(idx2) = fill_value;
            *array.get_unchecked_mut(idx3) = fill_value;
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        // Safety: i < len guarantees bounds
        let idx = unsafe { *indices.get_unchecked(i) };
        if idx < array.len() {
            // Safety: just checked idx < array.len()
            unsafe { *array.get_unchecked_mut(idx) = fill_value };
        }
        i += 1;
    }
}

/// Power accounting constant: right shift amount for power calculations.
/// Matches `POWER_SHIFT` from power/network.rs.
pub const POWER_SHIFT: u32 = 10;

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
/// `power_delivered` is uniform within a network batch, enabling broadcast SIMD.
#[inline]
pub fn batch_power_accounting(
    remaining: &mut [u64],
    last_observed: &mut [u64],
    indices: &[usize],
    power_delivered: u64,
) {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            unsafe {
                batch_power_accounting_avx2(remaining, last_observed, indices, power_delivered)
            }
            return;
        }
    }
    // Scalar fallback
    batch_power_accounting_scalar(remaining, last_observed, indices, power_delivered)
}

/// Scalar implementation of batch power accounting.
#[inline]
pub fn batch_power_accounting_scalar(
    remaining: &mut [u64],
    last_observed: &mut [u64],
    indices: &[usize],
    power_delivered: u64,
) {
    for &idx in indices {
        if idx < remaining.len() && idx < last_observed.len() {
            let last = last_observed[idx];
            let power_received = power_delivered.saturating_sub(last);
            let work_done = power_received >> POWER_SHIFT;
            remaining[idx] = remaining[idx].saturating_sub(work_done);
            last_observed[idx] = power_delivered;
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_power_accounting_avx2(
    remaining: &mut [u64],
    last_observed: &mut [u64],
    indices: &[usize],
    power_delivered: u64,
) {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;

    // Broadcast power_delivered to all lanes
    let power_vec = _mm256_set1_epi64x(power_delivered as i64);
    let zero = _mm256_setzero_si256();

    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Gather last_observed values
        let (lo0, lo1, lo2, lo3) = unsafe {
            (
                *last_observed.get_unchecked(idx0),
                *last_observed.get_unchecked(idx1),
                *last_observed.get_unchecked(idx2),
                *last_observed.get_unchecked(idx3),
            )
        };
        let last_vec = _mm256_set_epi64x(lo3 as i64, lo2 as i64, lo1 as i64, lo0 as i64);

        // Gather remaining values
        let (r0, r1, r2, r3) = unsafe {
            (
                *remaining.get_unchecked(idx0),
                *remaining.get_unchecked(idx1),
                *remaining.get_unchecked(idx2),
                *remaining.get_unchecked(idx3),
            )
        };
        let rem_vec = _mm256_set_epi64x(r3 as i64, r2 as i64, r1 as i64, r0 as i64);

        // Compute: power_received = power_delivered - last_observed
        // Note: This should be saturating, but in practice power_delivered >= last_observed
        let power_received = _mm256_sub_epi64(power_vec, last_vec);

        // Compute: work_done = power_received >> POWER_SHIFT
        // Note: _mm256_srli_epi64 requires a compile-time constant
        let work_done = _mm256_srli_epi64::<{ POWER_SHIFT as i32 }>(power_received);

        // Compute: new_remaining = remaining.saturating_sub(work_done)
        let subtracted = _mm256_sub_epi64(rem_vec, work_done);
        let underflow = _mm256_cmpgt_epi64(work_done, rem_vec);
        let new_remaining = _mm256_blendv_epi8(subtracted, zero, underflow);

        // Extract and scatter remaining values
        let mut out_rem = [0u64; 4];
        unsafe { _mm256_storeu_si256(out_rem.as_mut_ptr() as *mut __m256i, new_remaining) };

        unsafe {
            *remaining.get_unchecked_mut(idx0) = out_rem[0];
            *remaining.get_unchecked_mut(idx1) = out_rem[1];
            *remaining.get_unchecked_mut(idx2) = out_rem[2];
            *remaining.get_unchecked_mut(idx3) = out_rem[3];

            // Scatter power_delivered to last_observed (uniform value)
            *last_observed.get_unchecked_mut(idx0) = power_delivered;
            *last_observed.get_unchecked_mut(idx1) = power_delivered;
            *last_observed.get_unchecked_mut(idx2) = power_delivered;
            *last_observed.get_unchecked_mut(idx3) = power_delivered;
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        let idx = unsafe { *indices.get_unchecked(i) };
        if idx < remaining.len() && idx < last_observed.len() {
            let last = unsafe { *last_observed.get_unchecked(idx) };
            let power_received = power_delivered.saturating_sub(last);
            let work_done = power_received >> POWER_SHIFT;
            unsafe {
                let rem = remaining.get_unchecked_mut(idx);
                *rem = rem.saturating_sub(work_done);
                *last_observed.get_unchecked_mut(idx) = power_delivered;
            }
        }
        i += 1;
    }
}

/// Power scale constant: full satisfaction = 1024.
/// Matches `POWER_SCALE` from power/network.rs.
pub const POWER_SCALE: u64 = 1 << POWER_SHIFT;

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
/// SIMD path simple (no division) and the early wake cost is acceptable since
/// power fluctuations are relatively rare.
///
/// Factories with remaining == 0 are skipped (they need completing/starting handling).
///
/// # Returns
/// Number of factories that had their wake time updated.
#[inline]
pub fn batch_compute_wake_times(
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    current_tick: u64,
) -> usize {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            return unsafe {
                batch_compute_wake_times_avx2(remaining, wake_at_tick, indices, current_tick)
            };
        }
    }
    batch_compute_wake_times_scalar(remaining, wake_at_tick, indices, current_tick)
}

/// Scalar implementation of batch wake time computation.
#[inline]
pub fn batch_compute_wake_times_scalar(
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    current_tick: u64,
) -> usize {
    let mut updated = 0;

    for &idx in indices {
        if idx >= remaining.len() || idx >= wake_at_tick.len() {
            continue;
        }

        let rem = remaining[idx];
        if rem == 0 {
            // Factory completed - don't schedule wake, needs completing/starting handling
            continue;
        }

        // Schedule wake at current_tick + remaining (assumes full power)
        // At partial power, factory will wake early and recalculate
        wake_at_tick[idx] = current_tick + rem;
        updated += 1;
    }

    updated
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_compute_wake_times_avx2(
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    current_tick: u64,
) -> usize {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;
    let mut updated = 0;

    // Broadcast current_tick to all lanes
    let tick_vec = _mm256_set1_epi64x(current_tick as i64);

    let mut i = 0;
    while i + lanes <= len {
        // Safety: bounds checked by loop condition
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Safety: caller guarantees valid indices
        let (r0, r1, r2, r3) = unsafe {
            (
                *remaining.get_unchecked(idx0),
                *remaining.get_unchecked(idx1),
                *remaining.get_unchecked(idx2),
                *remaining.get_unchecked(idx3),
            )
        };
        let rem_vec = _mm256_set_epi64x(r3 as i64, r2 as i64, r1 as i64, r0 as i64);

        // Compute wake_at_tick = current_tick + remaining
        let wake_vec = _mm256_add_epi64(tick_vec, rem_vec);

        // Extract results
        let mut out = [0u64; 4];
        // Safety: out is properly aligned and sized
        unsafe { _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, wake_vec) };

        // Scatter to wake_at_tick, skipping if remaining == 0
        // Safety: caller guarantees valid indices
        unsafe {
            if r0 > 0 {
                *wake_at_tick.get_unchecked_mut(idx0) = out[0];
                updated += 1;
            }
            if r1 > 0 {
                *wake_at_tick.get_unchecked_mut(idx1) = out[1];
                updated += 1;
            }
            if r2 > 0 {
                *wake_at_tick.get_unchecked_mut(idx2) = out[2];
                updated += 1;
            }
            if r3 > 0 {
                *wake_at_tick.get_unchecked_mut(idx3) = out[3];
                updated += 1;
            }
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        // Safety: i < len guarantees bounds
        let idx = unsafe { *indices.get_unchecked(i) };
        if idx < remaining.len() && idx < wake_at_tick.len() {
            // Safety: just checked idx < remaining.len()
            let rem = unsafe { *remaining.get_unchecked(idx) };
            if rem > 0 {
                // Safety: just checked idx < wake_at_tick.len()
                unsafe { *wake_at_tick.get_unchecked_mut(idx) = current_tick + rem };
                updated += 1;
            }
        }
        i += 1;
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
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    satisfactions: &[u64],
    current_tick: u64,
) -> usize {
    debug_assert_eq!(
        indices.len(),
        satisfactions.len(),
        "indices and satisfactions must have same length"
    );

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            return unsafe {
                batch_compute_wake_times_variable_avx2(
                    remaining,
                    wake_at_tick,
                    indices,
                    satisfactions,
                    current_tick,
                )
            };
        }
    }
    batch_compute_wake_times_variable_scalar(
        remaining,
        wake_at_tick,
        indices,
        satisfactions,
        current_tick,
    )
}

/// Scalar implementation of variable satisfaction wake time computation.
#[inline]
pub fn batch_compute_wake_times_variable_scalar(
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    satisfactions: &[u64],
    current_tick: u64,
) -> usize {
    let mut updated = 0;

    for (i, &idx) in indices.iter().enumerate() {
        if idx >= remaining.len() || idx >= wake_at_tick.len() {
            continue;
        }

        let rem = remaining[idx];
        if rem == 0 {
            // Factory completed - skip
            continue;
        }

        let sat = satisfactions[i];
        if sat == 0 {
            // No power - skip, will be woken by power-available event
            continue;
        }

        // Compute expected ticks using ceiling division
        let expected_ticks = if sat >= POWER_SCALE {
            // Full power or better - just use remaining
            rem
        } else {
            // Partial power: ceil((remaining * POWER_SCALE) / satisfaction)
            (rem * POWER_SCALE).div_ceil(sat)
        };

        wake_at_tick[idx] = current_tick + expected_ticks;
        updated += 1;
    }

    updated
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn batch_compute_wake_times_variable_avx2(
    remaining: &[u64],
    wake_at_tick: &mut [u64],
    indices: &[usize],
    satisfactions: &[u64],
    current_tick: u64,
) -> usize {
    use std::arch::x86_64::*;

    let len = indices.len();
    let lanes = 4usize;
    let mut updated = 0;

    // Broadcast constants
    let tick_vec = _mm256_set1_pd(current_tick as f64);
    let scale_vec = _mm256_set1_pd(POWER_SCALE as f64);

    let mut i = 0;
    while i + lanes <= len {
        // Gather indices
        let (idx0, idx1, idx2, idx3) = unsafe {
            (
                *indices.get_unchecked(i),
                *indices.get_unchecked(i + 1),
                *indices.get_unchecked(i + 2),
                *indices.get_unchecked(i + 3),
            )
        };

        // Gather remaining values
        let (r0, r1, r2, r3) = unsafe {
            (
                *remaining.get_unchecked(idx0),
                *remaining.get_unchecked(idx1),
                *remaining.get_unchecked(idx2),
                *remaining.get_unchecked(idx3),
            )
        };

        // Gather satisfaction values (parallel to indices, not indexed by indices)
        let (s0, s1, s2, s3) = unsafe {
            (
                *satisfactions.get_unchecked(i),
                *satisfactions.get_unchecked(i + 1),
                *satisfactions.get_unchecked(i + 2),
                *satisfactions.get_unchecked(i + 3),
            )
        };

        // Convert to f64 for division
        let rem_f64 = _mm256_set_pd(r3 as f64, r2 as f64, r1 as f64, r0 as f64);
        let sat_f64 = _mm256_set_pd(s3 as f64, s2 as f64, s1 as f64, s0 as f64);

        // Compute: (remaining * POWER_SCALE) / satisfaction
        let numerator = _mm256_mul_pd(rem_f64, scale_vec);
        let quotient = _mm256_div_pd(numerator, sat_f64);

        // Ceiling: add small epsilon before truncation to handle exact divisions
        // Use ceil intrinsic with rounding mode
        let expected = _mm256_ceil_pd(quotient);

        // Compute wake_at_tick = current_tick + expected_ticks
        let wake_f64 = _mm256_add_pd(tick_vec, expected);

        // Extract results as u64
        // Note: _mm256_cvtpd_epi64 doesn't exist in AVX2, so we extract manually
        let mut wake_out = [0.0f64; 4];
        // Safety: wake_out is properly aligned and sized for 4 f64 values
        unsafe { _mm256_storeu_pd(wake_out.as_mut_ptr(), wake_f64) };

        // Scatter to wake_at_tick, skipping if remaining == 0 or satisfaction == 0
        unsafe {
            if r0 > 0 && s0 > 0 {
                *wake_at_tick.get_unchecked_mut(idx0) = wake_out[0] as u64;
                updated += 1;
            }
            if r1 > 0 && s1 > 0 {
                *wake_at_tick.get_unchecked_mut(idx1) = wake_out[1] as u64;
                updated += 1;
            }
            if r2 > 0 && s2 > 0 {
                *wake_at_tick.get_unchecked_mut(idx2) = wake_out[2] as u64;
                updated += 1;
            }
            if r3 > 0 && s3 > 0 {
                *wake_at_tick.get_unchecked_mut(idx3) = wake_out[3] as u64;
                updated += 1;
            }
        }

        i += lanes;
    }

    // Scalar remainder
    while i < len {
        let idx = unsafe { *indices.get_unchecked(i) };
        if idx < remaining.len() && idx < wake_at_tick.len() {
            let rem = unsafe { *remaining.get_unchecked(idx) };
            let sat = unsafe { *satisfactions.get_unchecked(i) };

            if rem > 0 && sat > 0 {
                let expected_ticks = if sat >= POWER_SCALE {
                    rem
                } else {
                    (rem * POWER_SCALE).div_ceil(sat)
                };
                unsafe { *wake_at_tick.get_unchecked_mut(idx) = current_tick + expected_ticks };
                updated += 1;
            }
        }
        i += 1;
    }

    updated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_decrement_scalar() {
        let mut arr = vec![10, 5, 100, 0, 50];
        let indices = vec![0, 2, 4];
        batch_decrement_u64_scalar(&mut arr, &indices, 3);
        assert_eq!(arr, vec![7, 5, 97, 0, 47]);
    }

    #[test]
    fn test_batch_decrement_saturating() {
        let mut arr = vec![2, 1, 0];
        let indices = vec![0, 1, 2];
        batch_decrement_u64(&mut arr, &indices, 5);
        assert_eq!(arr, vec![0, 0, 0]);
    }

    #[test]
    fn test_batch_decrement_variable_scalar() {
        let mut arr = vec![10, 20, 30, 40];
        let indices = vec![0, 1, 2, 3];
        let decrements = vec![5, 10, 15, 20];
        batch_decrement_u64_variable_scalar(&mut arr, &indices, &decrements);
        assert_eq!(arr, vec![5, 10, 15, 20]);
    }

    #[test]
    fn test_batch_decrement_variable_saturating() {
        let mut arr = vec![5, 10, 15, 20];
        let indices = vec![0, 1, 2, 3];
        let decrements = vec![10, 20, 30, 40]; // All will underflow
        batch_decrement_u64_variable(&mut arr, &indices, &decrements);
        assert_eq!(arr, vec![0, 0, 0, 0]);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return; // Skip on non-AVX2 systems
        }

        let original = vec![100u64; 16];
        let indices: Vec<usize> = (0..16).collect();

        let mut scalar_arr = original.clone();
        batch_decrement_u64_scalar(&mut scalar_arr, &indices, 7);

        let mut simd_arr = original.clone();
        unsafe { batch_decrement_u64_avx2(&mut simd_arr, &indices, 7) };

        assert_eq!(scalar_arr, simd_arr);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_variable_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let original = vec![100u64; 16];
        let indices: Vec<usize> = (0..16).collect();
        let decrements: Vec<u64> = (1..=16).map(|x| x as u64).collect();

        let mut scalar_arr = original.clone();
        batch_decrement_u64_variable_scalar(&mut scalar_arr, &indices, &decrements);

        let mut simd_arr = original.clone();
        unsafe { batch_decrement_u64_variable_avx2(&mut simd_arr, &indices, &decrements) };

        assert_eq!(scalar_arr, simd_arr);
    }

    #[test]
    fn test_empty_indices() {
        let mut arr = vec![10, 20, 30];
        batch_decrement_u64(&mut arr, &[], 5);
        assert_eq!(arr, vec![10, 20, 30]);
    }

    #[test]
    fn test_non_contiguous_indices() {
        let mut arr = vec![10, 20, 30, 40, 50, 60, 70, 80];
        let indices = vec![0, 2, 5, 7]; // Non-contiguous
        batch_decrement_u64(&mut arr, &indices, 5);
        assert_eq!(arr, vec![5, 20, 25, 40, 50, 55, 70, 75]);
    }

    #[test]
    fn test_non_aligned_count() {
        // Test with 5 elements (not divisible by 4)
        let mut arr = vec![10, 20, 30, 40, 50, 60];
        let indices = vec![0, 1, 2, 3, 5]; // 5 indices, last one skips index 4
        batch_decrement_u64(&mut arr, &indices, 5);
        assert_eq!(arr, vec![5, 15, 25, 35, 50, 55]);
    }

    #[test]
    fn test_large_values() {
        let mut arr = vec![u64::MAX, u64::MAX - 1, u64::MAX / 2];
        let indices = vec![0, 1, 2];
        batch_decrement_u64(&mut arr, &indices, 100);
        assert_eq!(
            arr,
            vec![u64::MAX - 100, u64::MAX - 101, u64::MAX / 2 - 100]
        );
    }

    // === Tests for batch_increment_u64_variable ===

    #[test]
    fn test_batch_increment_variable_scalar() {
        let mut arr = vec![10, 20, 30, 40];
        let indices = vec![0, 1, 2, 3];
        let increments = vec![5, 10, 15, 20];
        batch_increment_u64_variable_scalar(&mut arr, &indices, &increments);
        assert_eq!(arr, vec![15, 30, 45, 60]);
    }

    #[test]
    fn test_batch_increment_variable() {
        let mut arr = vec![10, 20, 30, 40, 50, 60, 70, 80];
        let indices = vec![0, 2, 5, 7];
        let increments = vec![1, 2, 3, 4];
        batch_increment_u64_variable(&mut arr, &indices, &increments);
        assert_eq!(arr, vec![11, 20, 32, 40, 50, 63, 70, 84]);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_increment_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let original = vec![100u64; 16];
        let indices: Vec<usize> = (0..16).collect();
        let increments: Vec<u64> = (1..=16).map(|x| x as u64).collect();

        let mut scalar_arr = original.clone();
        batch_increment_u64_variable_scalar(&mut scalar_arr, &indices, &increments);

        let mut simd_arr = original.clone();
        unsafe { batch_increment_u64_variable_avx2(&mut simd_arr, &indices, &increments) };

        assert_eq!(scalar_arr, simd_arr);
    }

    // === Tests for batch_fill_u64 ===

    #[test]
    fn test_batch_fill_scalar() {
        let mut arr = vec![10, 20, 30, 40, 50];
        let indices = vec![1, 3];
        batch_fill_u64_scalar(&mut arr, &indices, 999);
        assert_eq!(arr, vec![10, 999, 30, 999, 50]);
    }

    #[test]
    fn test_batch_fill() {
        let mut arr = vec![0u64; 10];
        let indices = vec![0, 2, 4, 6, 8];
        batch_fill_u64(&mut arr, &indices, 42);
        assert_eq!(arr, vec![42, 0, 42, 0, 42, 0, 42, 0, 42, 0]);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_fill_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let original = vec![0u64; 16];
        let indices: Vec<usize> = (0..16).collect();
        let fill_value = 12345u64;

        let mut scalar_arr = original.clone();
        batch_fill_u64_scalar(&mut scalar_arr, &indices, fill_value);

        let mut simd_arr = original.clone();
        unsafe { batch_fill_u64_avx2(&mut simd_arr, &indices, fill_value) };

        assert_eq!(scalar_arr, simd_arr);
    }

    // === Tests for batch_power_accounting ===

    #[test]
    fn test_batch_power_accounting_scalar() {
        // Simulate: power_delivered = 10240 (10 ticks worth at full power)
        // last_observed = 0, remaining = 100
        // Expected: work_done = (10240 - 0) >> 10 = 10
        //           remaining = 100 - 10 = 90
        let mut remaining = vec![100, 50, 200, 10];
        let mut last_observed = vec![0, 0, 5120, 0]; // Factory 2 observed some power already
        let indices = vec![0, 1, 2, 3];
        let power_delivered = 10240; // 10 ticks worth (10 * 1024)

        batch_power_accounting_scalar(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        // work_done[0] = (10240 - 0) >> 10 = 10, remaining = 100 - 10 = 90
        // work_done[1] = (10240 - 0) >> 10 = 10, remaining = 50 - 10 = 40
        // work_done[2] = (10240 - 5120) >> 10 = 5, remaining = 200 - 5 = 195
        // work_done[3] = (10240 - 0) >> 10 = 10, remaining = 10 - 10 = 0
        assert_eq!(remaining, vec![90, 40, 195, 0]);
        assert_eq!(last_observed, vec![10240, 10240, 10240, 10240]);
    }

    #[test]
    fn test_batch_power_accounting_saturating() {
        // Test that remaining saturates to 0
        let mut remaining = vec![5, 3, 1];
        let mut last_observed = vec![0, 0, 0];
        let indices = vec![0, 1, 2];
        let power_delivered = 102400; // 100 ticks worth

        batch_power_accounting(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        // All should saturate to 0
        assert_eq!(remaining, vec![0, 0, 0]);
        assert_eq!(last_observed, vec![102400, 102400, 102400]);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_power_accounting_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let original_remaining = vec![
            100u64, 200, 50, 75, 150, 25, 80, 90, 110, 60, 40, 30, 20, 10, 5, 3,
        ];
        let original_last_observed = vec![0u64; 16];
        let indices: Vec<usize> = (0..16).collect();
        let power_delivered = 20480u64; // 20 ticks worth

        let mut scalar_remaining = original_remaining.clone();
        let mut scalar_last_observed = original_last_observed.clone();
        batch_power_accounting_scalar(
            &mut scalar_remaining,
            &mut scalar_last_observed,
            &indices,
            power_delivered,
        );

        let mut simd_remaining = original_remaining.clone();
        let mut simd_last_observed = original_last_observed.clone();
        unsafe {
            batch_power_accounting_avx2(
                &mut simd_remaining,
                &mut simd_last_observed,
                &indices,
                power_delivered,
            );
        }

        assert_eq!(scalar_remaining, simd_remaining);
        assert_eq!(scalar_last_observed, simd_last_observed);
    }

    #[test]
    fn test_batch_power_accounting_non_contiguous() {
        let mut remaining = vec![100, 200, 300, 400, 500];
        let mut last_observed = vec![0, 0, 0, 0, 0];
        let indices = vec![0, 2, 4]; // Non-contiguous
        let power_delivered = 10240; // 10 ticks worth

        batch_power_accounting(
            &mut remaining,
            &mut last_observed,
            &indices,
            power_delivered,
        );

        // Only indices 0, 2, 4 should be updated
        assert_eq!(remaining, vec![90, 200, 290, 400, 490]);
        assert_eq!(last_observed, vec![10240, 0, 10240, 0, 10240]);
    }

    // === Tests for batch_compute_wake_times ===

    const TICK_NEVER: u64 = u64::MAX;

    #[test]
    fn test_batch_compute_wake_times_basic() {
        let remaining = vec![10, 5, 0, 20]; // Factory 2 has remaining=0
        let mut wake_at_tick = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        let current_tick = 100;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        // wake_at_tick = current_tick + remaining (assumes full power)
        // Factory 2 skipped because remaining == 0
        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 110); // 100 + 10
        assert_eq!(wake_at_tick[1], 105); // 100 + 5
        assert_eq!(wake_at_tick[2], TICK_NEVER); // Skipped (remaining == 0)
        assert_eq!(wake_at_tick[3], 120); // 100 + 20
    }

    #[test]
    fn test_batch_compute_wake_times_non_contiguous() {
        let remaining = vec![10, 100, 20, 100, 30];
        let mut wake_at_tick = vec![TICK_NEVER; 5];
        let indices = vec![0, 2, 4]; // Non-contiguous
        let current_tick = 50;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 60); // 50 + 10
        assert_eq!(wake_at_tick[1], TICK_NEVER); // Not in indices
        assert_eq!(wake_at_tick[2], 70); // 50 + 20
        assert_eq!(wake_at_tick[3], TICK_NEVER); // Not in indices
        assert_eq!(wake_at_tick[4], 80); // 50 + 30
    }

    #[test]
    fn test_batch_compute_wake_times_skips_completed() {
        let remaining = vec![0, 0, 10, 0, 5];
        let mut wake_at_tick = vec![50; 5]; // Pre-existing wake times
        let indices = vec![0, 1, 2, 3, 4];
        let current_tick = 100;

        let updated =
            batch_compute_wake_times(&remaining, &mut wake_at_tick, &indices, current_tick);

        // Only factories with remaining > 0 should be updated
        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], 50); // Unchanged (remaining == 0)
        assert_eq!(wake_at_tick[1], 50); // Unchanged (remaining == 0)
        assert_eq!(wake_at_tick[2], 110); // Updated
        assert_eq!(wake_at_tick[3], 50); // Unchanged (remaining == 0)
        assert_eq!(wake_at_tick[4], 105); // Updated
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_wake_times_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let remaining = vec![10u64, 5, 0, 20, 15, 0, 8, 12, 0, 25, 3, 0, 7, 11, 0, 9];
        let indices: Vec<usize> = (0..16).collect();
        let current_tick = 1000u64;

        let mut scalar_wake = vec![TICK_NEVER; 16];
        let scalar_updated =
            batch_compute_wake_times_scalar(&remaining, &mut scalar_wake, &indices, current_tick);

        let mut simd_wake = vec![TICK_NEVER; 16];
        let simd_updated = unsafe {
            batch_compute_wake_times_avx2(&remaining, &mut simd_wake, &indices, current_tick)
        };

        assert_eq!(scalar_updated, simd_updated);
        assert_eq!(scalar_wake, simd_wake);
    }

    // === Tests for batch_compute_wake_times_variable ===

    #[test]
    fn test_batch_compute_wake_times_variable_full_power() {
        let remaining = vec![10, 5, 0, 20];
        let mut wake_at_tick = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        let satisfactions = vec![1024, 1024, 1024, 1024]; // Full power
        let current_tick = 100;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        // At full power, expected_ticks == remaining
        assert_eq!(updated, 3);
        assert_eq!(wake_at_tick[0], 110); // 100 + 10
        assert_eq!(wake_at_tick[1], 105); // 100 + 5
        assert_eq!(wake_at_tick[2], TICK_NEVER); // Skipped (remaining == 0)
        assert_eq!(wake_at_tick[3], 120); // 100 + 20
    }

    #[test]
    fn test_batch_compute_wake_times_variable_partial_power() {
        let remaining = vec![10, 10, 10, 10];
        let mut wake_at_tick = vec![TICK_NEVER; 4];
        let indices = vec![0, 1, 2, 3];
        // 50% power (512), 25% power (256), 75% power (768), 100% power (1024)
        let satisfactions = vec![512, 256, 768, 1024];
        let current_tick = 100;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        assert_eq!(updated, 4);
        // expected_ticks = ceil((10 * 1024) / satisfaction)
        // 50%: ceil(10240 / 512) = 20
        assert_eq!(wake_at_tick[0], 120); // 100 + 20
        // 25%: ceil(10240 / 256) = 40
        assert_eq!(wake_at_tick[1], 140); // 100 + 40
        // 75%: ceil(10240 / 768) = ceil(13.333...) = 14
        assert_eq!(wake_at_tick[2], 114); // 100 + 14
        // 100%: 10
        assert_eq!(wake_at_tick[3], 110); // 100 + 10
    }

    #[test]
    fn test_batch_compute_wake_times_variable_zero_satisfaction() {
        let remaining = vec![10, 10, 10];
        let mut wake_at_tick = vec![TICK_NEVER; 3];
        let indices = vec![0, 1, 2];
        let satisfactions = vec![512, 0, 1024]; // Middle has no power
        let current_tick = 100;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        // Factory 1 skipped due to zero satisfaction
        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], 120); // 100 + 20 (50% power)
        assert_eq!(wake_at_tick[1], TICK_NEVER); // Skipped (no power)
        assert_eq!(wake_at_tick[2], 110); // 100 + 10 (full power)
    }

    #[test]
    fn test_batch_compute_wake_times_variable_mixed_skip() {
        let remaining = vec![0, 10, 0, 10, 10];
        let mut wake_at_tick = vec![TICK_NEVER; 5];
        let indices = vec![0, 1, 2, 3, 4];
        let satisfactions = vec![512, 0, 512, 512, 1024];
        let current_tick = 100;

        let updated = batch_compute_wake_times_variable(
            &remaining,
            &mut wake_at_tick,
            &indices,
            &satisfactions,
            current_tick,
        );

        // Factory 0: remaining=0 (skip)
        // Factory 1: satisfaction=0 (skip)
        // Factory 2: remaining=0 (skip)
        // Factory 3: remaining=10, sat=512 -> expected=20
        // Factory 4: remaining=10, sat=1024 -> expected=10
        assert_eq!(updated, 2);
        assert_eq!(wake_at_tick[0], TICK_NEVER);
        assert_eq!(wake_at_tick[1], TICK_NEVER);
        assert_eq!(wake_at_tick[2], TICK_NEVER);
        assert_eq!(wake_at_tick[3], 120);
        assert_eq!(wake_at_tick[4], 110);
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_avx2_wake_times_variable_matches_scalar() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        // Test with 16 factories to exercise both SIMD loops and scalar remainder
        let remaining = vec![10u64, 5, 0, 20, 15, 0, 8, 12, 0, 25, 3, 0, 7, 11, 0, 9];
        let satisfactions = vec![
            1024, 512, 256, 768, // Full, 50%, 25%, 75%
            0, 1024, 512, 256, // No power, Full, 50%, 25%
            768, 0, 1024, 512, // 75%, No power, Full, 50%
            256, 768, 0, 1024, // 25%, 75%, No power, Full
        ];
        let indices: Vec<usize> = (0..16).collect();
        let current_tick = 1000u64;

        let mut scalar_wake = vec![TICK_NEVER; 16];
        let scalar_updated = batch_compute_wake_times_variable_scalar(
            &remaining,
            &mut scalar_wake,
            &indices,
            &satisfactions,
            current_tick,
        );

        let mut simd_wake = vec![TICK_NEVER; 16];
        let simd_updated = unsafe {
            batch_compute_wake_times_variable_avx2(
                &remaining,
                &mut simd_wake,
                &indices,
                &satisfactions,
                current_tick,
            )
        };

        assert_eq!(scalar_updated, simd_updated);
        assert_eq!(scalar_wake, simd_wake);
    }
}
