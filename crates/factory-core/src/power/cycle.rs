//! Cyclic power modulation (day/night, wind, etc.).
//!
//! A [`PowerCycle`] defines a repeating piecewise-linear curve that produces
//! an intensity in `[0, POWER_SCALE]`. Cyclic generators register their
//! peak power on a specific cycle; effective output = peak × intensity / 1024.
//!
//! The cycle only recomputes its intensity every `update_interval` ticks,
//! limiting the frequency of satisfaction recalculations and factory wakeups.

use factory_types::Ticks;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::network::POWER_SCALE;

/// Index identifying a registered [`PowerCycle`].
///
/// Used to associate cyclic generators with their driving cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PowerCycleId(pub u8);

/// A repeating piecewise-linear power modulation curve.
///
/// Keyframes define `(tick_offset, intensity)` pairs sorted by `tick_offset`.
/// Between keyframes the intensity is linearly interpolated. The curve wraps
/// at `cycle_length`, interpolating from the last keyframe back to the first.
///
/// The intensity is only recomputed every `update_interval` ticks to limit
/// how often network satisfaction recalculates (and thus how often factories
/// are woken).
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PowerCycle {
    /// Length of one full cycle in ticks.
    cycle_length: Ticks,

    /// Sorted keyframes: `(tick_offset, intensity)`.
    /// `tick_offset` is in `[0, cycle_length)`. `intensity` is in `[0, POWER_SCALE]`.
    keyframes: Vec<(Ticks, u32)>,

    /// Only recompute the intensity every this many ticks.
    update_interval: Ticks,

    /// Current intensity (0..=POWER_SCALE).
    current_intensity: u32,

    /// Intensity before the most recent `update()` call (for change detection).
    previous_intensity: u32,

    /// Tick when the intensity was last recomputed.
    last_update_tick: Ticks,
}

impl PowerCycle {
    /// Creates a new power cycle from explicit keyframes.
    ///
    /// # Panics
    ///
    /// Panics if `keyframes` is empty, `cycle_length` is 0, `update_interval`
    /// is 0, or any keyframe has `tick_offset >= cycle_length` or
    /// `intensity > POWER_SCALE`.
    pub fn new(
        cycle_length: Ticks,
        mut keyframes: Vec<(Ticks, u32)>,
        update_interval: Ticks,
    ) -> Self {
        assert!(cycle_length > 0, "cycle_length must be > 0");
        assert!(!keyframes.is_empty(), "keyframes must not be empty");
        assert!(update_interval > 0, "update_interval must be > 0");
        for &(offset, intensity) in &keyframes {
            assert!(
                offset < cycle_length,
                "keyframe offset {offset} >= cycle_length {cycle_length}"
            );
            assert!(
                intensity as u64 <= POWER_SCALE,
                "keyframe intensity {intensity} > POWER_SCALE ({POWER_SCALE})"
            );
        }
        keyframes.sort_by_key(|&(offset, _)| offset);

        let initial_intensity = Self::interpolate_keyframes(&keyframes, cycle_length, 0);

        Self {
            cycle_length,
            keyframes,
            update_interval,
            current_intensity: initial_intensity,
            previous_intensity: initial_intensity,
            last_update_tick: 0,
        }
    }

    /// Creates a trapezoidal solar-style cycle.
    ///
    /// The curve is: 0 during `[0, dawn_start)`, ramps 0→POWER_SCALE during
    /// `[dawn_start, dawn_end)`, holds POWER_SCALE during `[dawn_end, dusk_start)`,
    /// ramps POWER_SCALE→0 during `[dusk_start, dusk_end)`, then 0 until wrap.
    ///
    /// All tick offsets are relative to the start of the cycle.
    pub fn solar(
        cycle_length: Ticks,
        dawn_start: Ticks,
        dawn_end: Ticks,
        dusk_start: Ticks,
        dusk_end: Ticks,
        update_interval: Ticks,
    ) -> Self {
        assert!(dawn_start < dawn_end, "dawn_start must be < dawn_end");
        assert!(dawn_end <= dusk_start, "dawn_end must be <= dusk_start");
        assert!(dusk_start < dusk_end, "dusk_start must be < dusk_end");
        assert!(dusk_end <= cycle_length, "dusk_end must be <= cycle_length");

        let keyframes = vec![
            (dawn_start, 0),
            (dawn_end, POWER_SCALE as u32),
            (dusk_start, POWER_SCALE as u32),
            (dusk_end, 0),
        ];

        Self::new(cycle_length, keyframes, update_interval)
    }

    /// Updates the cycle intensity for the given tick.
    ///
    /// Only recomputes if at least `update_interval` ticks have elapsed since
    /// the last recomputation. On non-update ticks, `changed()` returns false.
    pub fn update(&mut self, current_tick: Ticks) {
        self.previous_intensity = self.current_intensity;

        if current_tick.wrapping_sub(self.last_update_tick) < self.update_interval {
            return;
        }

        self.last_update_tick = current_tick;
        let phase = current_tick % self.cycle_length;
        self.current_intensity =
            Self::interpolate_keyframes(&self.keyframes, self.cycle_length, phase);
    }

    /// Returns the current intensity (0..=POWER_SCALE).
    pub fn intensity(&self) -> u32 {
        self.current_intensity
    }

    /// Test/utility constructor for a degenerate cycle pinned at a fixed
    /// intensity. `update()` is a no-op (the keyframes always interpolate
    /// to `intensity`); useful when exercising network logic that just
    /// needs `cycles[id].intensity()` to return a known value.
    pub fn fixed_intensity(intensity: u32) -> Self {
        assert!(
            intensity as u64 <= POWER_SCALE,
            "intensity {intensity} > POWER_SCALE ({POWER_SCALE})"
        );
        Self {
            cycle_length: 1,
            keyframes: vec![(0, intensity)],
            update_interval: 1,
            current_intensity: intensity,
            previous_intensity: intensity,
            last_update_tick: 0,
        }
    }

    /// Returns true if the intensity changed on the most recent `update()` call.
    pub fn changed(&self) -> bool {
        self.current_intensity != self.previous_intensity
    }

    /// Returns the cycle length in ticks.
    pub fn cycle_length(&self) -> Ticks {
        self.cycle_length
    }

    /// Returns the update interval in ticks.
    pub fn update_interval(&self) -> Ticks {
        self.update_interval
    }

    /// Linearly interpolates between keyframes at the given phase position.
    fn interpolate_keyframes(keyframes: &[(Ticks, u32)], cycle_length: Ticks, phase: Ticks) -> u32 {
        debug_assert!(!keyframes.is_empty());

        // Find the two keyframes that bracket `phase`.
        // keyframes is sorted by tick_offset.
        let idx = keyframes.partition_point(|&(offset, _)| offset <= phase);

        let (t0, v0, t1, v1) = if idx == 0 {
            // Before the first keyframe: wrap from last keyframe
            let (lt, lv) = keyframes[keyframes.len() - 1];
            let (ft, fv) = keyframes[0];
            // Wrap distance: from last keyframe through cycle end to first keyframe
            (lt, lv, ft + cycle_length, fv)
        } else if idx == keyframes.len() {
            // After the last keyframe: wrap to first keyframe
            let (lt, lv) = keyframes[keyframes.len() - 1];
            let (ft, fv) = keyframes[0];
            (lt, lv, ft + cycle_length, fv)
        } else {
            let (pt, pv) = keyframes[idx - 1];
            let (nt, nv) = keyframes[idx];
            (pt, pv, nt, nv)
        };

        // Adjust phase for wrap-around
        let effective_phase = if phase < t0 {
            phase + cycle_length
        } else {
            phase
        };

        let span = t1 - t0;
        if span == 0 {
            return v0;
        }

        let elapsed = effective_phase - t0;
        // Linear interpolation: v0 + (v1 - v0) * elapsed / span
        if v1 >= v0 {
            let delta = v1 - v0;
            v0 + ((delta as u64 * elapsed as u64) / span as u64) as u32
        } else {
            let delta = v0 - v1;
            v0 - ((delta as u64 * elapsed as u64) / span as u64) as u32
        }
    }
}

impl std::fmt::Debug for PowerCycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PowerCycle")
            .field("cycle_length", &self.cycle_length)
            .field("keyframes", &self.keyframes)
            .field("update_interval", &self.update_interval)
            .field("current_intensity", &self.current_intensity)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_cycle_always_returns_same_value() {
        // Single keyframe at tick 0 with full power
        let mut cycle = PowerCycle::new(1000, vec![(0, POWER_SCALE as u32)], 1);
        assert_eq!(cycle.intensity(), POWER_SCALE as u32);

        cycle.update(500);
        assert_eq!(cycle.intensity(), POWER_SCALE as u32);
        assert!(!cycle.changed());
    }

    #[test]
    fn linear_ramp_interpolates_correctly() {
        // Ramp from 0 at tick 0 to POWER_SCALE at tick 1000
        let mut cycle = PowerCycle::new(1000, vec![(0, 0), (999, POWER_SCALE as u32)], 1);

        // At tick 0: should be 0
        cycle.update(0);
        assert_eq!(cycle.intensity(), 0);

        // At midpoint (tick 500): should be ~half
        cycle.update(500);
        let mid = cycle.intensity();
        assert!(
            (mid as i64 - POWER_SCALE as i64 / 2).unsigned_abs() <= 1,
            "midpoint was {mid}, expected ~{}",
            POWER_SCALE / 2
        );
    }

    #[test]
    fn solar_preset_has_correct_shape() {
        // 1000 tick cycle, dawn 100-200, dusk 800-900
        let mut cycle = PowerCycle::solar(1000, 100, 200, 800, 900, 1);

        // Night (tick 0): should be 0
        cycle.update(0);
        assert_eq!(cycle.intensity(), 0);

        // Mid-dawn (tick 150): should be ~half
        cycle.update(150);
        let dawn_mid = cycle.intensity();
        assert!(
            (dawn_mid as i64 - POWER_SCALE as i64 / 2).unsigned_abs() <= 1,
            "dawn mid was {dawn_mid}, expected ~{}",
            POWER_SCALE / 2
        );

        // Full day (tick 500): should be POWER_SCALE
        cycle.update(500);
        assert_eq!(cycle.intensity(), POWER_SCALE as u32);

        // Mid-dusk (tick 850): should be ~half
        cycle.update(850);
        let dusk_mid = cycle.intensity();
        assert!(
            (dusk_mid as i64 - POWER_SCALE as i64 / 2).unsigned_abs() <= 1,
            "dusk mid was {dusk_mid}, expected ~{}",
            POWER_SCALE / 2
        );

        // Night again (tick 950): should be 0
        cycle.update(950);
        assert_eq!(cycle.intensity(), 0);
    }

    #[test]
    fn update_interval_skips_intermediate_ticks() {
        let mut cycle =
            PowerCycle::new(1000, vec![(0, 0), (500, POWER_SCALE as u32), (999, 0)], 100);

        // Initial state at tick 0
        assert_eq!(cycle.intensity(), 0);

        // Tick 50: within update_interval, should not recompute
        cycle.update(50);
        assert!(!cycle.changed());
        assert_eq!(cycle.intensity(), 0);

        // Tick 100: at update interval boundary, should recompute
        cycle.update(100);
        assert!(cycle.changed());
        assert!(cycle.intensity() > 0);
    }

    #[test]
    fn wrapping_at_cycle_boundary() {
        // Cycle length 100, keyframe at 90 with POWER_SCALE, keyframe at 10 with 0
        // Between 90 and 10 (wrapping), should interpolate POWER_SCALE→0
        let mut cycle = PowerCycle::new(100, vec![(10, 0), (90, POWER_SCALE as u32)], 1);

        // At tick 90: should be POWER_SCALE
        cycle.update(90);
        assert_eq!(cycle.intensity(), POWER_SCALE as u32);

        // At tick 10: should be 0
        cycle.update(10);
        assert_eq!(cycle.intensity(), 0);

        // At tick 0 (between 90 and 10 wrapping): should be ~half
        cycle.update(100); // tick 100 = phase 0
        let wrap_mid = cycle.intensity();
        assert!(
            (wrap_mid as i64 - POWER_SCALE as i64 / 2).unsigned_abs() <= 1,
            "wrap mid was {wrap_mid}, expected ~{}",
            POWER_SCALE / 2
        );
    }

    #[test]
    fn changed_only_on_actual_change() {
        let mut cycle = PowerCycle::new(1000, vec![(0, 0), (500, POWER_SCALE as u32)], 1);

        // First update at tick 0
        cycle.update(0);
        assert!(!cycle.changed()); // 0 → 0, no change

        // Update at tick 1: intensity changes slightly
        cycle.update(1);
        // May or may not change depending on integer math
        // At tick 0→1 with span 500, delta 1024: 1024*1/500 = 2
        assert!(cycle.changed()); // 0 → 2

        // Same tick again (won't recompute due to interval, but interval=1 so it will)
        cycle.update(1);
        assert!(!cycle.changed()); // same value
    }

    #[test]
    #[should_panic(expected = "cycle_length must be > 0")]
    fn zero_cycle_length_panics() {
        PowerCycle::new(0, vec![(0, 0)], 1);
    }

    #[test]
    #[should_panic(expected = "keyframes must not be empty")]
    fn empty_keyframes_panics() {
        PowerCycle::new(100, vec![], 1);
    }

    #[test]
    #[should_panic(expected = "update_interval must be > 0")]
    fn zero_update_interval_panics() {
        PowerCycle::new(100, vec![(0, 0)], 0);
    }

    #[test]
    #[should_panic(expected = "keyframe offset")]
    fn keyframe_offset_out_of_range_panics() {
        PowerCycle::new(100, vec![(100, 0)], 1);
    }

    #[test]
    #[should_panic(expected = "keyframe intensity")]
    fn keyframe_intensity_out_of_range_panics() {
        PowerCycle::new(100, vec![(0, POWER_SCALE as u32 + 1)], 1);
    }
}
