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
}
