//! SoA storage for belt sleep/wake state.
//!
//! `BeltSleepArrays` manages the scheduling metadata for belt lazy evaluation,
//! separate from the `Belt` data structure itself. This follows the SoA Type
//! Placement Guidelines: SoA types belong alongside their domain entity.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::logistics::belt::Belt;
use crate::logistics::belt_endpoints::{
    BeltAdvanceResult, BeltBatchClassification, BeltClassificationResult,
};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{BeltGeneration, BeltId, TICK_NEVER, Ticks};
use std::collections::BTreeSet;

// =============================================================================
// Belt Sleep Arrays (SoA storage for belt sleep/wake state)
// =============================================================================

/// Bespoke tombstoned SoA for belt sleep/wake state: per-tick `drain_due`
/// iteration over narrow `u16` `BeltId` keys with a `PackedBitmap` liveness
/// bitmap and parallel `Vec` columns.
/// Indexed by BeltId.0 (dense indices within segment).
///
/// ## Slot lifecycle invariants
///
/// `BeltId` is a narrow `u16` slot index; the per-slot
/// `generations: Vec<BeltGeneration>` sidecar lives inside this struct and is consulted
/// only at wire ingress via `Universe::validate_belt_ref`.
/// Internal `is_valid` checks are pure liveness.
///
/// The `add` and `remove` methods are the only sanctioned slot-lifecycle
/// mutators and must honor the atomicity contract documented in
/// `crates/factory-core/src/utils/soa_lifecycle.rs` — stale
/// `wake_at_tick` entries from a prior occupant would otherwise wake the
/// new occupant on the wrong schedule, breaking determinism.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct BeltSleepArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<BeltGeneration>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Min-first set of reusable slot indices (from removed belts).
    free_list: BTreeSet<u16>,

    // === HOT PATH ===
    /// Scheduled wake tick - checked during drain_due_belts.
    /// Uses `TICK_NEVER` to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,

    // === WARM PATH ===
    /// Last computed tick - for lazy observation
    last_computed_tick: Vec<Ticks>,
}

impl BeltSleepArrays {
    /// Creates a new empty belt sleep arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of belts tracked.
    pub fn len(&self) -> usize {
        self.wake_at_tick.len()
    }

    /// Returns true if there are no belts.
    pub fn is_empty(&self) -> bool {
        self.wake_at_tick.is_empty()
    }

    /// Adds a belt's sleep state, scheduled for `current_tick + 1`.
    ///
    /// `current_tick` anchors `last_computed_tick` so the belt's first
    /// `run_lazy` gets `elapsed = 1` instead of fast-forwarding through
    /// all ticks since tick 0.
    ///
    /// Returns a `BeltId` for the new (or reused) slot. The caller must ensure
    /// `Segment::belts` is updated to match: overwrite `belts[id.idx()]` when
    /// reusing a slot, or push when appending.
    pub fn add(&mut self, current_tick: Ticks) -> BeltId {
        let wake_tick = current_tick + 1;
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.wake_at_tick[idx] = wake_tick;
            self.last_computed_tick[idx] = current_tick;
            self.dead_count -= 1;
            BeltId::new(reuse_idx)
        } else {
            let idx = self.wake_at_tick.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "BeltId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(BeltGeneration::ZERO);
            self.wake_at_tick.push(wake_tick);
            self.last_computed_tick.push(current_tick);
            BeltId::new(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: get_wake_at_tick() provided by WakeableArrays trait
    // Note: drain_due() and wake() are shadowed by inherent methods below.

    /// Sentinel used by [`drain_due`](Self::drain_due) to mark belts as
    /// "not scheduled" without using `TICK_NEVER`. This lets
    /// [`wake`](Self::wake) distinguish belts genuinely sleeping at
    /// `TICK_NEVER` from those whose wake was consumed by drain_due.
    const DRAIN_CLEARED: Ticks = TICK_NEVER - 1;

    /// Drains belt IDs that are due to run at the current tick.
    ///
    /// Companion to [`WakeableArrays::drain_due_into`]. Uses `DRAIN_CLEARED`
    /// instead of `TICK_NEVER` so that event wakes arriving between drain_due
    /// and the belt's post-execution reschedule don't trigger lct resets.
    pub fn drain_due(&mut self, current_tick: Ticks) -> Vec<BeltId> {
        let (alive, wake_ticks) = self.drain_due_parts();
        let mut result = Vec::new();
        for idx in alive.iter_set_bits() {
            if wake_ticks[idx] <= current_tick {
                wake_ticks[idx] = Self::DRAIN_CLEARED;
                result.push(BeltId::new(idx as u16));
            }
        }
        result
    }

    /// Wakes a belt at the given tick, resetting `last_computed_tick` when
    /// waking from genuine sleep (`TICK_NEVER`).
    ///
    /// Shadows [`WakeableArrays::wake`] to prevent fast-forwarding: when a
    /// belt sleeps at `TICK_NEVER` (output blocked, empty with no input, etc.),
    /// items were not making progress. Resetting `last_computed_tick` to
    /// `tick - 1` ensures the first `run_lazy` after wake gets `elapsed = 1`
    /// instead of the entire sleep duration.
    ///
    /// Belts at `DRAIN_CLEARED` (set by drain_due earlier this tick) are woken
    /// without lct reset — they're about to run and will have `mark_computed`
    /// called shortly.
    ///
    /// `tracking` (if `Some`) gets the belt's dirty bit set — every wake
    /// implies the belt's observable state changed (item arrived, topology
    /// shift, etc.) so client cache layers should resync. Pass `None` for
    /// server-only builds, test code, or the rare case where a wake
    /// genuinely has no observable effect.
    pub fn wake(
        &mut self,
        id: BeltId,
        tick: Ticks,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) {
        let idx = id.idx();
        if let Some(slot) = self.wake_at_tick.get_mut(idx)
            && *slot > tick
        {
            if *slot == TICK_NEVER
                && let Some(lct) = self.last_computed_tick.get_mut(idx)
            {
                *lct = tick.saturating_sub(1);
            }
            *slot = tick;
            if let Some(t) = tracking {
                t.mark_belt_dirty(self.wake_at_tick.len(), id);
            }
            // Write-only wake-trace (no-op without `wake-trace`).
            crate::utils::wake_trace::record(
                crate::utils::wake_trace::WakeKind::Belt,
                idx as u32,
                tick,
            );
        }
    }

    /// Reschedule a belt after execution.
    ///
    /// Directly writes the result's `wake_at_tick` (bypassing [`wake`](Self::wake)'s
    /// "only-if-earlier" guard — the belt just ran, this IS the correct next
    /// wake) and marks it computed. Handles both timed wakes and genuine sleep
    /// (`TICK_NEVER`).
    #[inline]
    pub fn reschedule_after_execution(
        &mut self,
        id: BeltId,
        wake_at_tick: Ticks,
        current_tick: Ticks,
    ) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = wake_at_tick;
        }
        self.mark_computed(id, current_tick);
    }

    /// Removes a belt, marking it as a tombstone.
    ///
    /// Returns `true` if the belt was removed, `false` if the ID was invalid.
    /// Note: The actual Belt in Segment::belts must also be handled separately.
    ///
    /// Clears the wake schedule and delegates the `is_alive` / `dead_count`
    /// / `free_list` sequence to `TombstonedArrays::mark_removed`. Sets
    /// the belt's bit in `tracking.belt_removed` (if provided) so client
    /// cache pruning can observe the tombstone — pass `None` for server-
    /// only builds that don't track cache state.
    pub fn remove(
        &mut self,
        id: BeltId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        self.wake_at_tick[id.idx()] = TICK_NEVER;
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_belt_removed(self.wake_at_tick.len(), id);
        }
        true
    }

    /// Returns the last computed tick for a belt.
    #[inline]
    pub fn last_computed_tick(&self, id: BeltId) -> Ticks {
        self.last_computed_tick.get(id.idx()).copied().unwrap_or(0)
    }

    /// Marks a belt as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.idx()) {
            *slot = tick;
        }
    }

    // ========================================================================
    // Batch Classification and Execution
    // ========================================================================

    /// Classify a set of belts for batch execution.
    ///
    /// Returns grouped belt IDs by their execution state. Classifies belts that
    /// have a timed wake due (wake_at_tick <= current_tick).
    ///
    /// # Arguments
    /// * `belt_ids` - Belt IDs to classify
    /// * `belts` - Belt data for state inspection
    /// * `has_input_fn` - Returns true if belt has an input source (edge or router)
    /// * `has_output_fn` - Returns true if belt has an output sink (edge or router)
    /// * `is_batchable_fn` - Returns true if belt can be batched (not in SCC, no conflicts)
    pub(crate) fn classify_batch(
        &self,
        belt_ids: &[BeltId],
        belts: &[Belt],
        has_input_fn: impl Fn(BeltId) -> bool,
        has_output_fn: impl Fn(BeltId) -> bool,
        is_batchable_fn: impl Fn(BeltId) -> bool,
        result: &mut BeltClassificationResult,
    ) {
        result.clear();

        for &bid in belt_ids {
            // Note: Caller is responsible for pre-filtering to due belts.
            // drain_due_belts already cleared wake_at_tick for due belts (one-shot semantics).

            let belt = match belts.get(bid.idx()) {
                Some(b) => b,
                None => continue,
            };

            // Batch-level policy gate (router contention, SCC, conflicts)
            if !is_batchable_fn(bid) {
                result.scalar.push(bid);
                continue;
            }

            let has_input = has_input_fn(bid);
            let has_output = has_output_fn(bid);

            match belt.classify(has_input, has_output) {
                BeltBatchClassification::EmptyNoInput => result.empty_no_input.push(bid),
                BeltBatchClassification::EmptyWithInput => result.empty_with_input.push(bid),
                BeltBatchClassification::CanAdvanceInternal => result.can_advance.push(bid),
                BeltBatchClassification::NeedsEndpointRun => result.needs_endpoint_run.push(bid),
                BeltBatchClassification::NeedsOutputDrain => result.needs_output.push(bid),
                BeltBatchClassification::StalledNoOutput => result.stalled.push(bid),
                BeltBatchClassification::NeedsScalar => result.scalar.push(bid),
            }
        }
    }

    /// Apply batch results from belt advancement.
    ///
    /// Updates sleep state for all belts based on their advance results.
    /// Note: wake_at_tick in BeltAdvanceResult is now an absolute tick, not relative.
    pub(crate) fn apply_advance_results(
        &mut self,
        results: &[(BeltId, BeltAdvanceResult)],
        current_tick: Ticks,
    ) {
        for &(bid, ref result) in results {
            self.reschedule_after_execution(bid, result.wake_at_tick, current_tick);
        }
    }

    /// Batch set multiple belts to genuine sleep (`TICK_NEVER`).
    ///
    /// Used for empty belts with no input or stalled belts. Sets `TICK_NEVER`
    /// directly (not `DRAIN_CLEARED`) so that the next [`wake`](Self::wake)
    /// resets `last_computed_tick`.
    pub(crate) fn set_sleeping_batch(&mut self, belt_ids: &[BeltId], current_tick: Ticks) {
        for &bid in belt_ids {
            if let Some(slot) = self.wake_at_tick.get_mut(bid.idx()) {
                *slot = TICK_NEVER;
            }
            self.mark_computed(bid, current_tick);
        }
    }
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

crate::utils::soa_macros::impl_tombstoned_arrays!(
    BeltSleepArrays,
    BeltId,
    narrow,
    u16,
    generation = BeltGeneration,
    columns = [wake_at_tick, last_computed_tick]
);

impl WakeableArrays for BeltSleepArrays {
    // The inherent `BeltSleepArrays::wake` (with `last_computed_tick` reset)
    // shadows the trait default for direct calls; this const only satisfies
    // the trait bound. Belt wake events are recorded in that inherent body.
    const WAKE_TRACE_KIND: crate::utils::wake_trace::WakeKind =
        crate::utils::wake_trace::WakeKind::Belt;

    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    fn drain_due_parts(&mut self) -> (&PackedBitmap, &mut [Ticks]) {
        (&self.is_alive, &mut self.wake_at_tick)
    }

    /// Overrides the default `drain_due_into` to use `DRAIN_CLEARED` instead
    /// of `TICK_NEVER`.
    ///
    /// This matches the inherent [`drain_due`](BeltSleepArrays::drain_due) semantics:
    /// wakes arriving between drain and post-execution reschedule don't trigger
    /// spurious `last_computed_tick` resets.
    fn drain_due_into(&mut self, current_tick: Ticks, target: &mut PackedBitmap) {
        let (alive, wake_ticks) = self.drain_due_parts();
        for idx in alive.iter_set_bits() {
            if wake_ticks[idx] <= current_tick {
                wake_ticks[idx] = BeltSleepArrays::DRAIN_CLEARED;
                target.set(idx);
            }
        }
    }

    #[inline]
    fn mark_dirty_in_tracking(
        tracking: &mut crate::utils::CacheTracking,
        arena_len: usize,
        id: BeltId,
    ) {
        tracking.mark_belt_dirty(arena_len, id);
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::belt_endpoints::{BeltAdvanceResult, BeltClassificationResult};
    use crate::logistics::{Belt, Stack};
    use crate::utils::WakeableArrays;
    use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE};

    fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
        Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
    }

    #[test]
    fn compact_tail_drops_trailing_dead_slots() {
        let mut arr = BeltSleepArrays::new();
        let ids: Vec<_> = (0..10).map(|_| arr.add(0)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id, None);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.dead_count(), 0);
        // Next allocate extends past the old tail.
        assert_eq!(arr.add(0).idx(), 5);
    }

    #[test]
    fn classify_batch_groups_by_state() {
        let mut belts = vec![
            belt_with_slots(10, ITEM_SIZE as BeltSpeed), // Empty, no input -> empty_no_input
            belt_with_slots(10, ITEM_SIZE as BeltSpeed), // Empty, has input -> empty_with_input
            belt_with_slots(10, ITEM_SIZE as BeltSpeed), // Has items, no endpoints -> can_advance
        ];
        assert!(belts[2].add_item(Stack::new(1, 1)));

        let mut arrays = BeltSleepArrays::new();
        arrays.add(0); // Belt 0 - wake_at_tick = 1
        arrays.add(0); // Belt 1 - wake_at_tick = 1
        arrays.add(0); // Belt 2 - wake_at_tick = 1

        let belt_ids = vec![BeltId::new(0), BeltId::new(1), BeltId::new(2)];
        // Use current_tick = 1 so belts are due (wake_at_tick <= current_tick)
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &belts,
            |bid| bid.idx() == 1, // Belt 1 has input
            |_| false,            // No outputs
            |_| true,             // All batchable
            &mut result,
        );

        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0));
        assert_eq!(result.empty_with_input.len(), 1);
        assert_eq!(result.empty_with_input[0], BeltId::new(1));
        assert_eq!(result.can_advance.len(), 1);
        assert_eq!(result.can_advance[0], BeltId::new(2));
    }

    #[test]
    fn classify_batch_classifies_all_provided_belts() {
        // classify_batch now assumes the caller has pre-filtered to due belts.
        // It classifies ALL provided belts regardless of wake status.
        let belts = vec![belt_with_slots(10, ITEM_SIZE as BeltSpeed)];
        let mut arrays = BeltSleepArrays::new();
        arrays.add(0);
        arrays.clear_scheduled_wake(BeltId::new(0)); // Belt is sleeping

        let belt_ids = vec![BeltId::new(0)];
        // Even though belt has no wake scheduled, it will be classified
        // (caller is responsible for pre-filtering via drain_due_belts)
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &belts,
            |_| false,
            |_| false,
            |_| true,
            &mut result,
        );

        // Belt is empty with no input, so classified as empty_no_input
        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0));
        assert!(result.sleeping.is_empty());
    }

    #[test]
    fn drain_due_belts_returns_only_due_belts() {
        // The wake filtering now happens in drain_due_belts, not classify_batch.
        // This test verifies drain_due_belts correctly filters by wake_at_tick.
        let mut arrays = BeltSleepArrays::new();
        arrays.add(0); // Belt 0: wake_at_tick = 1
        arrays.add(0); // Belt 1: wake_at_tick = 1
        arrays.clear_scheduled_wake(BeltId::new(0)); // Clear belt 0's wake
        arrays.wake(BeltId::new(0), 10, None); // Schedule belt 0 for tick 10

        // At tick 5, only belt 1 is due (belt 0 is at tick 10)
        let due = arrays.drain_due(5);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1));

        // Belt 1's wake is now cleared (one-shot), reschedule it for tick 15
        arrays.wake(BeltId::new(1), 15, None);

        // At tick 10, belt 0 is due
        let due = arrays.drain_due(10);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(0));

        // At tick 15, belt 1 is due
        let due = arrays.drain_due(15);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1));
    }

    #[test]
    fn apply_advance_results_updates_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add(0);
        arrays.add(0);

        let results = vec![
            (
                BeltId::new(0),
                BeltAdvanceResult {
                    wake_at_tick: 15, // Now absolute tick
                    item_newly_at_front: false,
                    space_newly_at_back: false,
                },
            ),
            (
                BeltId::new(1),
                BeltAdvanceResult {
                    wake_at_tick: TICK_NEVER,
                    item_newly_at_front: true,
                    space_newly_at_back: false,
                },
            ),
        ];

        arrays.apply_advance_results(&results, 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0)), 15);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0)), 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1)), 10);
    }

    #[test]
    fn classify_item_at_front_with_input_routes_to_endpoint_run() {
        use crate::logistics::MultiStack;

        // Belt with item at front (stalled) but has an input source.
        // Should be classified as NeedsEndpointRun so it can continue
        // pulling items from its source until completely full.
        let belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance, // 5 slots
            ITEM_SIZE as BeltSpeed,
            0,                                   // empty_space_front = 0 (item at front)
            (ITEM_SIZE * 4) as BeltDistance,     // empty_space_back = 4 slots free
            vec![(MultiStack::new(1, 1), None)], // 1 item at front
        );

        let mut arrays = BeltSleepArrays::new();
        arrays.add(0);

        let belt_ids = vec![BeltId::new(0)];
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &[belt],
            |_| true,  // has input
            |_| false, // no output (dangling)
            |_| true,
            &mut result,
        );

        // Should NOT be stalled — should route to endpoint run to pull more items
        assert!(
            result.stalled.is_empty(),
            "Belt with input should not be stalled"
        );
        assert_eq!(
            result.needs_endpoint_run.len(),
            1,
            "Belt with item at front and input should need endpoint run"
        );
    }

    #[test]
    fn classify_item_at_front_no_input_no_output_stalls() {
        use crate::logistics::MultiStack;

        // Belt with item at front, no input, no output — truly stalled.
        let belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0, // item at front
            (ITEM_SIZE * 4) as BeltDistance,
            vec![(MultiStack::new(1, 1), None)],
        );

        let mut arrays = BeltSleepArrays::new();
        arrays.add(0);

        let belt_ids = vec![BeltId::new(0)];
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &[belt],
            |_| false, // no input
            |_| false, // no output
            |_| true,
            &mut result,
        );

        assert_eq!(
            result.stalled.len(),
            1,
            "Belt with no input/output should stall"
        );
        assert!(result.needs_endpoint_run.is_empty());
    }

    #[test]
    fn set_sleeping_batch_clears_wake_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add(0);
        arrays.add(0);
        arrays.wake(BeltId::new(0), 100, None);
        arrays.wake(BeltId::new(1), 200, None);

        arrays.set_sleeping_batch(&[BeltId::new(0), BeltId::new(1)], 50);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0)), TICK_NEVER);
        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0)), 50);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1)), 50);
    }

    /// Event-waking a belt from `TICK_NEVER` must reset `last_computed_tick`
    /// to `tick - 1` so the next `run_lazy` computes `elapsed = 1` (not the
    /// full sleep duration). A subsequent `current_tick + 1` wake set after
    /// execution must then dispatch on the very next tick.
    #[test]
    fn wake_from_tick_never_resets_lct_and_next_tick_dispatches() {
        let mut arrays = BeltSleepArrays::new();
        let bid = arrays.add(40);

        arrays.set_sleeping_batch(&[bid], 100);
        assert_eq!(arrays.get_wake_at_tick(bid), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(bid), 100);

        arrays.wake(bid, 150, None);
        assert_eq!(arrays.get_wake_at_tick(bid), 150);
        assert_eq!(
            arrays.last_computed_tick(bid),
            149,
            "event-wake from TICK_NEVER must make the next run_lazy elapsed exactly 1"
        );

        let due = arrays.drain_due(150);
        assert_eq!(due, vec![bid]);
        arrays.reschedule_after_execution(bid, 151, 150);
        assert_eq!(arrays.get_wake_at_tick(bid), 151);
        assert_eq!(arrays.last_computed_tick(bid), 150);

        let due = arrays.drain_due(151);
        assert_eq!(
            due,
            vec![bid],
            "a current_tick + 1 wake recorded after execution must dispatch next tick"
        );
    }
}
