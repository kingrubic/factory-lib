//! Render time representation for sub-tick interpolation.
//!
//! This module provides [`RenderTick`], which combines an integer simulation tick
//! with a fractional component for smooth rendering between simulation ticks.
//!
//! # Example
//!
//! ```
//! use factory_client::RenderTick;
//!
//! // Halfway between tick 100 and 101
//! let render = RenderTick::new(100, 0.5);
//!
//! // Compute elapsed time from a sync point
//! let elapsed = render.elapsed_from(95); // Returns 5.5
//! ```

use factory_types::Ticks;

/// Render time representation for sub-tick interpolation.
///
/// Combines an integer tick with fractional progress through that tick.
/// Used by cache entries to compute smoothly interpolated values for rendering.
///
/// The fraction is clamped to `[0.0, 1.0]` on construction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RenderTick {
    /// The integer simulation tick.
    pub tick: Ticks,
    /// Fractional progress through the tick, in range `[0.0, 1.0]`.
    pub fraction: f32,
}

impl RenderTick {
    /// Creates a new render tick.
    ///
    /// The fraction is clamped to `[0.0, 1.0]`.
    pub fn new(tick: Ticks, fraction: f32) -> Self {
        Self {
            tick,
            fraction: fraction.clamp(0.0, 1.0),
        }
    }

    /// Creates a render tick at an exact simulation tick (fraction = 0).
    pub fn at_tick(tick: Ticks) -> Self {
        Self {
            tick,
            fraction: 0.0,
        }
    }

    /// Returns the elapsed time since a sync tick, as a float.
    ///
    /// This is the primary method used by cache entries to compute
    /// interpolated values.
    ///
    /// # Example
    ///
    /// ```
    /// use factory_client::RenderTick;
    ///
    /// let render = RenderTick::new(105, 0.5);
    /// let elapsed = render.elapsed_from(100); // Returns 5.5
    /// ```
    pub fn elapsed_from(&self, sync_tick: Ticks) -> f32 {
        (self.tick.saturating_sub(sync_tick)) as f32 + self.fraction
    }

    /// Returns the total render time as a float (tick + fraction).
    pub fn as_f64(&self) -> f64 {
        self.tick as f64 + self.fraction as f64
    }
}

impl Default for RenderTick {
    fn default() -> Self {
        Self {
            tick: 0,
            fraction: 0.0,
        }
    }
}

impl From<Ticks> for RenderTick {
    fn from(tick: Ticks) -> Self {
        Self::at_tick(tick)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_clamps_fraction() {
        let r = RenderTick::new(100, -0.5);
        assert_eq!(r.fraction, 0.0);

        let r = RenderTick::new(100, 1.5);
        assert_eq!(r.fraction, 1.0);

        let r = RenderTick::new(100, 0.5);
        assert_eq!(r.fraction, 0.5);
    }

    #[test]
    fn at_tick_has_zero_fraction() {
        let r = RenderTick::at_tick(42);
        assert_eq!(r.tick, 42);
        assert_eq!(r.fraction, 0.0);
    }

    #[test]
    fn elapsed_from_computes_correctly() {
        let r = RenderTick::new(105, 0.5);
        assert_eq!(r.elapsed_from(100), 5.5);

        let r = RenderTick::new(100, 0.0);
        assert_eq!(r.elapsed_from(100), 0.0);

        // Saturating sub for sync_tick > tick
        let r = RenderTick::new(50, 0.5);
        assert_eq!(r.elapsed_from(100), 0.5);
    }

    #[test]
    fn from_ticks_conversion() {
        let r: RenderTick = 100.into();
        assert_eq!(r.tick, 100);
        assert_eq!(r.fraction, 0.0);
    }

    #[test]
    fn partial_eq_works() {
        let a = RenderTick::new(100, 0.5);
        let b = RenderTick::new(100, 0.5);
        let c = RenderTick::new(100, 0.6);
        let d = RenderTick::new(101, 0.5);

        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_ne!(a, d);
    }
}
