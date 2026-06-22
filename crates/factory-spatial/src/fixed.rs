//! Deterministic fixed-point scalar for the spatial distance metric.
//!
//! `factory-lib` is a lockstep simulation: the drone distance metric must be
//! **bit-identical across platforms** (x86 / ARM / WASM). `f32` `sqrt`/`ceil`
//! are not guaranteed identical across targets, so distance and trip-cost
//! arithmetic use this integer-backed Q-format type instead of `f32` — the
//! same class of fix `FluidNetwork` applies with its `FLUID_SCALE` scalar.
//!
//! **Representation.** A newtype over `i64` holding a Q-format value with
//! [`FRAC_BITS`] fractional bits. All products and the Euclidean `isqrt`
//! accumulate in `i128` / `u128` so that 3-D world-coordinate distances cannot
//! overflow: coordinates are `i32`, so a coordinate *difference* is bounded by
//! `2^32`; a 3-D squared sum is `< 3 · 2^64 < 2^66`, and the scaled `isqrt`
//! input `< 2^(66 + 2·FRAC_BITS)` stays inside `u128` for any `FRAC_BITS ≤ 30`.
//!
//! Used by the `WorldCoords` / `LocalCoords` distance metric and the
//! `transport_cost` trip-cost math (both in `factory-drone`).

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// Fractional bits in the Q-format. 16 ⇒ 1/65536-unit precision; with `i64`
/// storage that leaves 47 integer bits, far above the ~`2^33` maximum distance
/// (`isqrt` of a 3-D `i32`-difference square sum). Tunable up to 30 before the
/// scaled-`isqrt` input risks the `u128` ceiling (see module docs).
pub const FRAC_BITS: u32 = 16;

/// The raw Q-format value of `1.0`.
const ONE_RAW: i64 = 1 << FRAC_BITS;

/// A deterministic Q-format fixed-point scalar (see module docs).
///
/// `Ord`/`Eq`/`Hash` are exact (integer comparison) — unlike `f32`, there is no
/// `NaN` and no `partial_cmp` fallback, so it can be a total sort key.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct Fixed(pub i64);

impl Fixed {
    /// `0.0`.
    pub const ZERO: Fixed = Fixed(0);
    /// `1.0`.
    pub const ONE: Fixed = Fixed(ONE_RAW);

    /// From a whole-unit integer count. `n` must fit after the Q-format
    /// shift (`|n| < 2^(63 - FRAC_BITS)`), else `n << FRAC_BITS` overflows
    /// `i64`; debug-asserted, since every caller is bounded by
    /// `i32`-derived deltas (the Manhattan `dx + dy` path).
    #[inline]
    pub const fn from_int(n: i64) -> Self {
        debug_assert!(
            n >= -(1i64 << (63 - FRAC_BITS)) && n < (1i64 << (63 - FRAC_BITS)),
            "from_int input overflows the Q-format shift"
        );
        Fixed(n << FRAC_BITS)
    }

    /// From a raw Q-format value (the underlying `i64`).
    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Fixed(raw)
    }

    /// The underlying raw Q-format value.
    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    /// Floor to a whole-unit integer (rounds toward −∞).
    #[inline]
    pub const fn floor_to_int(self) -> i64 {
        self.0 >> FRAC_BITS
    }

    /// Ceil to a whole-unit integer (rounds toward +∞). Sign-correct.
    #[inline]
    pub const fn ceil_to_int(self) -> i64 {
        let floor = self.0 >> FRAC_BITS;
        if self.0 & (ONE_RAW - 1) != 0 {
            floor + 1
        } else {
            floor
        }
    }

    /// Euclidean distance between two 2-D integer points given as deltas
    /// `dx = ax − bx`, `dy = ay − by`. The squared sum and the scaled `isqrt`
    /// accumulate in `u128`; deltas are assumed to derive from `i32`
    /// coordinates (`|d| ≤ 2^32`), so no overflow (see module docs).
    #[inline]
    pub fn hypot2(dx: i64, dy: i64) -> Fixed {
        Self::hypot_raw(dx as i128 * dx as i128 + dy as i128 * dy as i128)
    }

    /// Euclidean distance between two 3-D integer points given as deltas.
    #[inline]
    pub fn hypot3(dx: i64, dy: i64, dz: i64) -> Fixed {
        Self::hypot_raw(dx as i128 * dx as i128 + dy as i128 * dy as i128 + dz as i128 * dz as i128)
    }

    /// `sqrt(sum_of_squares)` in Q-format, **rounded to nearest** (not floored)
    /// so the metric is an unbiased quantization of the true Euclidean distance
    /// — exact when `sum_sq` scaled is a perfect square (e.g. integer 3-4-5
    /// triples). A bare `isqrt` floors, which systematically undershoots the
    /// distance and (through the `ceil`'d cost math) undercharges by up to a sub-
    /// quantum at high rates. `sum_sq` is a non-negative square sum (`< 2^66`
    /// for `i32` deltas); the `<< 2·FRAC_BITS` scaling keeps it inside `u128`.
    #[inline]
    fn hypot_raw(sum_sq: i128) -> Fixed {
        debug_assert!(sum_sq >= 0, "square sum is non-negative");
        let scaled = (sum_sq as u128) << (2 * FRAC_BITS);
        let root = scaled.isqrt();
        // Round to nearest: step up iff `scaled` is past the midpoint `r²+r`
        // between `r²` and `(r+1)²`. Exact (no step) when `scaled` is a perfect
        // square. `root ≤ 2^49`, so `root*root` stays in `u128`.
        let rounded = if scaled - root * root > root {
            root + 1
        } else {
            root
        };
        Fixed(rounded as i64)
    }

    /// `ceil(self · factor)` as an integer, in `u128` (caller saturates to the
    /// output type). Assumes `self ≥ 0` and `factor ≥ 0` — the trip-cost
    /// `energy = static + ceil(distance · energy_per_distance)` shape. Overflow
    /// safe: `self.raw ≤ 2^49`, `factor ≤ 2^32` ⇒ product `≤ 2^81 < u128`.
    #[inline]
    pub fn mul_ceil_int(self, factor: u64) -> u128 {
        debug_assert!(self.0 >= 0, "distance is non-negative");
        let prod = self.0 as u128 * factor as u128;
        (prod + (ONE_RAW as u128 - 1)) >> FRAC_BITS
    }

    /// `ceil(self / divisor)` as an integer, in `u128` (caller saturates).
    /// Assumes `self ≥ 0` — the trip-cost
    /// `ticks = ceil(distance / distance_per_tick)` shape. `divisor == 0`
    /// returns `0` (the caller's `per_tick == 0 ⇒ instant` case) rather than
    /// panicking; `debug_assert`-guarded since every caller already gates
    /// `per_tick > 0`.
    #[inline]
    pub fn div_ceil_int(self, divisor: u64) -> u128 {
        debug_assert!(self.0 >= 0, "distance is non-negative");
        debug_assert!(
            divisor > 0,
            "divisor is positive (caller gates per_tick > 0)"
        );
        if divisor == 0 {
            return 0;
        }
        let denom = (ONE_RAW as u128) * divisor as u128;
        (self.0 as u128).div_ceil(denom)
    }
}

impl std::ops::Add for Fixed {
    type Output = Fixed;
    #[inline]
    fn add(self, rhs: Fixed) -> Fixed {
        Fixed(self.0 + rhs.0)
    }
}

impl std::ops::Sub for Fixed {
    type Output = Fixed;
    #[inline]
    fn sub(self, rhs: Fixed) -> Fixed {
        Fixed(self.0 - rhs.0)
    }
}

impl std::ops::Neg for Fixed {
    type Output = Fixed;
    #[inline]
    fn neg(self) -> Fixed {
        Fixed(-self.0)
    }
}

impl std::ops::AddAssign for Fixed {
    #[inline]
    fn add_assign(&mut self, rhs: Fixed) {
        self.0 += rhs.0;
    }
}

impl std::ops::SubAssign for Fixed {
    #[inline]
    fn sub_assign(&mut self, rhs: Fixed) {
        self.0 -= rhs.0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn int_round_trip() {
        assert_eq!(Fixed::from_int(0), Fixed::ZERO);
        assert_eq!(Fixed::from_int(1), Fixed::ONE);
        assert_eq!(Fixed::from_int(5).floor_to_int(), 5);
        assert_eq!(Fixed::from_int(-3).floor_to_int(), -3);
        assert_eq!(Fixed::from_raw(ONE_RAW).raw(), ONE_RAW);
    }

    #[test]
    fn floor_and_ceil_signed() {
        // 1.5
        let one_and_half = Fixed(ONE_RAW + (ONE_RAW >> 1));
        assert_eq!(one_and_half.floor_to_int(), 1);
        assert_eq!(one_and_half.ceil_to_int(), 2);
        // exact integer: ceil == floor
        assert_eq!(Fixed::from_int(4).ceil_to_int(), 4);
        // -1.5  → floor -2, ceil -1
        let neg = Fixed(-(ONE_RAW + (ONE_RAW >> 1)));
        assert_eq!(neg.floor_to_int(), -2);
        assert_eq!(neg.ceil_to_int(), -1);
    }

    #[test]
    fn add_sub_neg() {
        assert_eq!(Fixed::from_int(2) + Fixed::from_int(3), Fixed::from_int(5));
        assert_eq!(Fixed::from_int(5) - Fixed::from_int(3), Fixed::from_int(2));
        assert_eq!(-Fixed::from_int(4), Fixed::from_int(-4));
        let mut a = Fixed::from_int(1);
        a += Fixed::from_int(2);
        a -= Fixed::from_int(1);
        assert_eq!(a, Fixed::from_int(2));
    }

    #[test]
    fn hypot_exact_triples() {
        // 3-4-5 and 2-3-6-7 are exact Pythagorean cases.
        assert_eq!(Fixed::hypot2(3, 4), Fixed::from_int(5));
        assert_eq!(Fixed::hypot2(-3, 4), Fixed::from_int(5));
        assert_eq!(Fixed::hypot3(2, 3, 6), Fixed::from_int(7));
        assert_eq!(Fixed::hypot2(0, 0), Fixed::ZERO);
    }

    #[test]
    fn hypot_irrational_is_between_floor_and_ceil() {
        // sqrt(2) ≈ 1.41421356; floor 1, ceil 2; ~1.4142 in Q-format.
        let d = Fixed::hypot2(1, 1);
        assert_eq!(d.floor_to_int(), 1);
        assert_eq!(d.ceil_to_int(), 2);
        // exactly the round-to-nearest of the true scaled value.
        let true_round = (2.0_f64.sqrt() * (1i64 << FRAC_BITS) as f64).round() as i64;
        assert_eq!(
            d.raw(),
            true_round,
            "d={} true_round={}",
            d.raw(),
            true_round
        );
    }

    #[test]
    fn hypot_large_coords_no_overflow() {
        // Max-magnitude i32 coordinate difference: 2^31 - (-(2^31)) is ~2^32,
        // but a single diff fits i33; use the largest realistic single delta.
        let d = i32::MAX as i64 - i32::MIN as i64; // = 2^32 - 1
        let dist = Fixed::hypot2(d, d);
        // sqrt(2)*d, must be finite, positive, and ordered above a 1-D leg.
        assert!(dist > Fixed::from_raw(0));
        assert!(dist > Fixed::hypot2(d, 0));
    }

    #[test]
    fn mul_ceil_and_div_ceil_match_cost_shape() {
        // distance 2.5, energy_per_distance 4 → ceil(2.5*4)=10
        let d = Fixed(2 * ONE_RAW + (ONE_RAW >> 1));
        assert_eq!(d.mul_ceil_int(4), 10);
        // exact product: 2.0 * 3 → 6 (no rounding up)
        assert_eq!(Fixed::from_int(2).mul_ceil_int(3), 6);
        // distance 5.0 / per_tick 2 → ceil(2.5)=3
        assert_eq!(Fixed::from_int(5).div_ceil_int(2), 3);
        // exact: 6.0 / 3 → 2
        assert_eq!(Fixed::from_int(6).div_ceil_int(3), 2);
    }

    #[test]
    fn ord_is_total() {
        let mut v = [Fixed::from_int(3), Fixed::hypot2(1, 1), Fixed::ZERO];
        v.sort();
        assert_eq!(v, [Fixed::ZERO, Fixed::hypot2(1, 1), Fixed::from_int(3)]);
    }

    #[test]
    fn rkyv_round_trip() {
        let v = Fixed::hypot2(3, 4);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&v).unwrap();
        let back: Fixed = rkyv::from_bytes::<Fixed, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(v, back);
    }
}
