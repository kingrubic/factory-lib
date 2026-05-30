//! Write-only, deterministic wake-event recorder for the determinism parity
//! harness (the `factory-spatial` extraction; see
//! `docs/claude/` plan). Gated behind the `wake-trace` Cargo feature.
//!
//! ## The byte-identical-behavior invariant
//!
//! The simulation **only ever appends** to this recorder — it never reads it
//! back, never branches on it, never lets it influence scheduling. Therefore
//! enabling `wake-trace` cannot change any simulation behavior. That is
//! precisely the property that makes a recorded `wake_traj` a valid
//! byte-identical-*behavior* oracle: a missed, extra, or mistimed wake (the
//! silent-stall class of bug — see memory `feedback-wake-correctness-test-
//! emphasis`) changes the recorded event multiset even when a checkpoint
//! `state_hash` would mask it.
//!
//! When the feature is off, every public fn is an `#[inline]` empty body and
//! the global recorder does not exist (same no-op shape as
//! [`crate::utils::cache_tracking`]).

/// Entity-kind tag for a wake event. **Stable `u8` discriminants** — the
/// trace rolling hash is part of a committed golden, so these MUST NOT be
/// renumbered or reordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WakeKind {
    /// `FactoryArrays::wake` (generic [`crate::utils::WakeableArrays`] body).
    Factory = 0,
    /// `RouterArrays::wake` (generic [`crate::utils::WakeableArrays`] body).
    Router = 1,
    /// `BeltSleepArrays::wake` (belts, incl. station-slot belt neighbours).
    Belt = 2,
    /// `factory_spatial::SegmentStationSpatialIndex::wake` — immediate
    /// station wake (no target tick). Pre-Phase 7a-ii: was
    /// `SegmentStationArrays::wake` in `factory-core`; the wake state
    /// moved with the columns to the spatial-owned index but the
    /// discriminant stays `3` (golden-pinned, NEVER renumber).
    Station = 3,
    /// `factory_spatial::SegmentStationSpatialIndex::schedule_wake` —
    /// timed station wake (pre-Phase 7a-ii: `SegmentStationArrays::schedule_wake`;
    /// discriminant `4` is golden-pinned).
    StationScheduled = 4,
}

#[cfg(feature = "wake-trace")]
mod imp {
    use super::WakeKind;
    use crate::Ticks;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    struct WakeTraceState {
        /// Ambient tick of the wake context, set once per orchestrator tick
        /// by `factory_spatial::composition::CompositionDriver::run` (see the
        /// public `set_current_tick` doc below; `Universe::run` is deleted) and
        /// by the harness around between-tick mutation batches. Immediate
        /// station wakes take no tick argument, so this supplies their event
        /// tick.
        current_tick: Ticks,
        /// Per-tick buckets of `(kind as u8, entity_id, wake_tick)`. Each
        /// bucket is sorted before hashing, so the trace is independent of
        /// the nondeterministic cross-thread append order of the parallel
        /// segment pass while still being sensitive to any missed / extra /
        /// mistimed wake.
        events: BTreeMap<Ticks, Vec<(u8, u32, u32)>>,
    }

    impl WakeTraceState {
        const fn new() -> Self {
            Self {
                current_tick: 0,
                events: BTreeMap::new(),
            }
        }
    }

    static WAKE_TRACE: Mutex<WakeTraceState> = Mutex::new(WakeTraceState::new());

    fn with_state<R>(f: impl FnOnce(&mut WakeTraceState) -> R) -> R {
        // Panic-resilient: a panicking test must not poison the recorder for
        // the rest of the run.
        let mut g = WAKE_TRACE.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut g)
    }

    pub(super) fn set_current_tick(tick: Ticks) {
        with_state(|s| s.current_tick = tick);
    }

    pub(super) fn record(kind: WakeKind, entity_id: u32, wake_tick: Ticks) {
        with_state(|s| {
            let t = s.current_tick;
            s.events
                .entry(t)
                .or_default()
                .push((kind as u8, entity_id, wake_tick));
        });
    }

    pub(super) fn record_immediate(kind: WakeKind, entity_id: u32) {
        with_state(|s| {
            let t = s.current_tick;
            s.events
                .entry(t)
                .or_default()
                .push((kind as u8, entity_id, t));
        });
    }

    pub(super) fn reset() {
        with_state(|s| {
            s.current_tick = 0;
            s.events.clear();
        });
    }

    pub(super) fn rolling_hash() -> u64 {
        with_state(|s| {
            // Chained: acc_{i} = xxh3(acc_{i-1} || tick || sorted bucket).
            let mut acc: u64 = 0xcbf2_9ce4_8422_2325;
            for (tick, bucket) in s.events.iter() {
                let mut b = bucket.clone();
                b.sort_unstable();
                let mut buf = Vec::with_capacity(8 + 8 + b.len() * 9);
                buf.extend_from_slice(&acc.to_le_bytes());
                buf.extend_from_slice(&tick.to_le_bytes());
                for (k, id, wt) in &b {
                    buf.push(*k);
                    buf.extend_from_slice(&id.to_le_bytes());
                    buf.extend_from_slice(&wt.to_le_bytes());
                }
                acc = xxhash_rust::xxh3::xxh3_64(&buf);
            }
            acc
        })
    }

    pub(super) fn events_at(tick: Ticks) -> Vec<(u8, u32, u32)> {
        with_state(|s| {
            let mut v = s.events.get(&tick).cloned().unwrap_or_default();
            v.sort_unstable();
            v
        })
    }
}

use crate::Ticks;

/// Sets the ambient tick for subsequent immediate station wakes.
///
/// **Caller contract (post-Phase-7 review D5):** the sole production
/// caller is `factory_spatial::composition::CompositionDriver::run`
/// (the multi-addon orchestrator), which calls this once per
/// orchestrator tick immediately after entering the `world_tick`
/// span — BEFORE any addon hook. Pre-D5 the call lived inside
/// `SpatialSim::pre_core_structural` (now folded into `Addon::pre_core`);
/// the
/// hoist eliminates the ambient-state ownership ambiguity that a
/// second addon would have introduced (a second addon calling this
/// mid-tick would corrupt the byte-identity bucket the parity oracle
/// asserts). The parity-test harness also sets it explicitly at
/// scenario boundaries (`crates/factory-spatial/tests/parity/`) for
/// scenario isolation; those are not within-tick advances.
///
/// **Setting this once per production tick** + the per-tick bucket
/// being **sorted before hashing** is what makes
/// `record_immediate` relocations within the same tick / same
/// `commit_segment_batch_paired` wake_traj-byte-identical (the
/// load-bearing claim for Phase 7c's
/// `crate::world::Segment.port_observables` tick-time wake channel
/// and [`crate::world::mutation::CommitResult::port_observables`]
/// commit-time wake channel — the post-7c replacements for the pre-7c
/// `pending_station_wakes` / `stations_woken` channels).
///
/// **Do not call this from a `factory_spatial::composition::Addon`
/// hook.** The orchestrator owns the call. Calling it mid-tick from an
/// addon corrupts the bucket and breaks the byte-identity argument.
#[inline]
pub fn set_current_tick(tick: Ticks) {
    #[cfg(feature = "wake-trace")]
    imp::set_current_tick(tick);
    #[cfg(not(feature = "wake-trace"))]
    let _ = tick;
}

/// Records a wake whose target tick is known at the call site
/// (Factory/Router/Belt scheduled wakes; timed station wakes).
#[inline]
pub fn record(kind: WakeKind, entity_id: u32, wake_tick: Ticks) {
    #[cfg(feature = "wake-trace")]
    imp::record(kind, entity_id, wake_tick);
    #[cfg(not(feature = "wake-trace"))]
    let _ = (kind, entity_id, wake_tick);
}

/// Records an immediate station wake (no target tick — woken "now"); the
/// event tick is the ambient `current_tick`.
#[inline]
pub fn record_immediate(kind: WakeKind, entity_id: u32) {
    #[cfg(feature = "wake-trace")]
    imp::record_immediate(kind, entity_id);
    #[cfg(not(feature = "wake-trace"))]
    let _ = (kind, entity_id);
}

/// Clears all recorded events and resets the ambient tick. The parity harness
/// calls this before each scenario (the recorder is a process global because
/// wakes fire on pool worker threads).
#[inline]
pub fn reset() {
    #[cfg(feature = "wake-trace")]
    imp::reset();
}

/// Folds the recorded events into a single representation-independent rolling
/// hash (ticks ascending, each bucket sorted, hashed in a chain). Returns `0`
/// when the feature is off.
#[inline]
pub fn rolling_hash() -> u64 {
    #[cfg(feature = "wake-trace")]
    {
        imp::rolling_hash()
    }
    #[cfg(not(feature = "wake-trace"))]
    {
        0
    }
}

/// Sorted snapshot of `(kind, entity_id, wake_tick)` events recorded at
/// `tick`, for targeted per-disposition / per-event-kind assertions in
/// scenario tests. Empty when the feature is off.
#[inline]
pub fn events_at(tick: Ticks) -> Vec<(u8, u32, u32)> {
    #[cfg(feature = "wake-trace")]
    {
        imp::events_at(tick)
    }
    #[cfg(not(feature = "wake-trace"))]
    {
        let _ = tick;
        Vec::new()
    }
}
