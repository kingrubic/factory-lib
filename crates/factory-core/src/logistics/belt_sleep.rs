//! SoA storage for belt sleep/wake state.
//!
//! `BeltSleepArrays` manages the scheduling metadata for belt lazy evaluation,
//! separate from the `Belt` data structure itself. This follows the SoA Type
//! Placement Guidelines: SoA types belong alongside their domain entity.

use crate::logistics::belt::Belt;
use crate::logistics::belt_endpoints::{
    BeltAdvanceResult, BeltBatchClassification, BeltClassificationResult,
};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{BeltId, TICK_NEVER, Ticks};

// =============================================================================
// Belt Sleep Arrays (SoA storage for belt sleep/wake state)
// =============================================================================

/// SoA storage for belt sleep/wake state.
/// Indexed by BeltId.0 (dense indices within segment).
#[derive(Debug, Default, PartialEq)]
pub struct BeltSleepArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<u32>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Free list of reusable slot indices (from removed belts).
    free_list: Vec<u32>,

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

    /// Adds a belt's sleep state (scheduled for tick 1).
    ///
    /// Note: Unlike FactoryArrays/RouterArrays, this doesn't do slot reuse
    /// because Belt storage is managed separately in Segment::belts.
    pub fn add(&mut self) {
        let idx = self.wake_at_tick.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(1); // Schedule for tick 1
        self.last_computed_tick.push(0);
    }

    /// Adds a belt with initial state (for deserialization).
    pub fn add_with_state(&mut self, wake_at_tick: Ticks, last_computed_tick: Ticks) {
        let idx = self.wake_at_tick.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(wake_at_tick);
        self.last_computed_tick.push(last_computed_tick);
    }

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: wake(), clear_scheduled_wake(), get_wake_at_tick(), drain_due() provided by WakeableArrays trait

    /// Removes a belt, marking it as a tombstone.
    ///
    /// Returns `true` if the belt was removed, `false` if the ID was invalid.
    /// Note: The actual Belt in Segment::belts must also be handled separately.
    ///
    /// This method also clears the wake schedule, unlike the generic `mark_removed()`.
    pub fn remove(&mut self, id: BeltId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.wake_at_tick[idx] = TICK_NEVER;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns the generation for a belt slot by index.
    ///
    /// Used for constructing valid BeltIds when iterating.
    #[inline]
    pub fn generation(&self, idx: usize) -> u32 {
        self.generations.get(idx).copied().unwrap_or(0)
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
    /// * `current_tick` - Current simulation tick (for timed wake check)
    /// * `has_input_fn` - Returns true if belt has an input source (edge or router)
    /// * `has_output_fn` - Returns true if belt has an output sink (edge or router)
    /// * `is_batchable_fn` - Returns true if belt can be batched (not in SCC, no conflicts)
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn classify_batch(
        &self,
        belt_ids: &[BeltId],
        belts: &[Belt],
        _current_tick: Ticks,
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
            // Clear the one-shot wake that was just processed
            self.clear_scheduled_wake(bid);

            // Schedule the next wake if provided
            if result.wake_at_tick != TICK_NEVER {
                self.wake(bid, result.wake_at_tick);
            }

            self.mark_computed(bid, current_tick);
        }
    }

    /// Batch set multiple belts to sleeping state.
    ///
    /// Used for empty belts with no input or stalled belts.
    pub(crate) fn set_sleeping_batch(&mut self, belt_ids: &[BeltId], current_tick: Ticks) {
        for &bid in belt_ids {
            self.clear_scheduled_wake(bid);
            self.mark_computed(bid, current_tick);
        }
    }
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

impl TombstonedArrays for BeltSleepArrays {
    type Id = BeltId;

    #[inline]
    fn is_alive(&self) -> &PackedBitmap {
        &self.is_alive
    }

    #[inline]
    fn is_alive_mut(&mut self) -> &mut PackedBitmap {
        &mut self.is_alive
    }

    #[inline]
    fn generations(&self) -> &[u32] {
        &self.generations
    }

    #[inline]
    fn generations_mut(&mut self) -> &mut Vec<u32> {
        &mut self.generations
    }

    #[inline]
    fn dead_count(&self) -> usize {
        self.dead_count
    }

    #[inline]
    fn set_dead_count(&mut self, count: usize) {
        self.dead_count = count;
    }

    #[inline]
    fn free_list_mut(&mut self) -> &mut Vec<u32> {
        &mut self.free_list
    }
}

impl WakeableArrays for BeltSleepArrays {
    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    fn drain_due_parts(&mut self) -> (&PackedBitmap, &[u32], &mut [Ticks]) {
        (&self.is_alive, &self.generations, &mut self.wake_at_tick)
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
    use factory_types::ITEM_SIZE;

    fn belt_with_slots(slots: u32, speed: u32) -> Belt {
        Belt::new(slots * ITEM_SIZE, speed)
    }

    #[test]
    fn classify_batch_groups_by_state() {
        let mut belts = vec![
            belt_with_slots(10, ITEM_SIZE), // Empty, no input -> empty_no_input
            belt_with_slots(10, ITEM_SIZE), // Empty, has input -> empty_with_input
            belt_with_slots(10, ITEM_SIZE), // Has items, no endpoints -> can_advance
        ];
        assert!(belts[2].add_item(Stack::new(1, 1)));

        let mut arrays = BeltSleepArrays::new();
        arrays.add(); // Belt 0 - wake_at_tick = 1
        arrays.add(); // Belt 1 - wake_at_tick = 1
        arrays.add(); // Belt 2 - wake_at_tick = 1

        let belt_ids = vec![BeltId::new(0, 0), BeltId::new(1, 0), BeltId::new(2, 0)];
        // Use current_tick = 1 so belts are due (wake_at_tick <= current_tick)
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &belts,
            1,                    // current_tick = 1, belts scheduled at tick 1 are due
            |bid| bid.idx() == 1, // Belt 1 has input
            |_| false,            // No outputs
            |_| true,             // All batchable
            &mut result,
        );

        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0, 0));
        assert_eq!(result.empty_with_input.len(), 1);
        assert_eq!(result.empty_with_input[0], BeltId::new(1, 0));
        assert_eq!(result.can_advance.len(), 1);
        assert_eq!(result.can_advance[0], BeltId::new(2, 0));
    }

    #[test]
    fn classify_batch_classifies_all_provided_belts() {
        // classify_batch now assumes the caller has pre-filtered to due belts.
        // It classifies ALL provided belts regardless of wake status.
        let belts = vec![belt_with_slots(10, ITEM_SIZE)];
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.clear_scheduled_wake(BeltId::new(0, 0)); // Belt is sleeping

        let belt_ids = vec![BeltId::new(0, 0)];
        // Even though belt has no wake scheduled, it will be classified
        // (caller is responsible for pre-filtering via drain_due_belts)
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &belts,
            0,
            |_| false,
            |_| false,
            |_| true,
            &mut result,
        );

        // Belt is empty with no input, so classified as empty_no_input
        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0, 0));
        assert!(result.sleeping.is_empty());
    }

    #[test]
    fn drain_due_belts_returns_only_due_belts() {
        // The wake filtering now happens in drain_due_belts, not classify_batch.
        // This test verifies drain_due_belts correctly filters by wake_at_tick.
        let mut arrays = BeltSleepArrays::new();
        arrays.add(); // Belt 0: wake_at_tick = 1
        arrays.add(); // Belt 1: wake_at_tick = 1
        arrays.clear_scheduled_wake(BeltId::new(0, 0)); // Clear belt 0's wake
        arrays.wake(BeltId::new(0, 0), 10); // Schedule belt 0 for tick 10

        // At tick 5, only belt 1 is due (belt 0 is at tick 10)
        let due = arrays.drain_due(5);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1, 0));

        // Belt 1's wake is now cleared (one-shot), reschedule it for tick 15
        arrays.wake(BeltId::new(1, 0), 15);

        // At tick 10, belt 0 is due
        let due = arrays.drain_due(10);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(0, 0));

        // At tick 15, belt 1 is due
        let due = arrays.drain_due(15);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1, 0));
    }

    #[test]
    fn apply_advance_results_updates_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.add();

        let results = vec![
            (
                BeltId::new(0, 0),
                BeltAdvanceResult {
                    wake_at_tick: 15, // Now absolute tick
                    item_newly_at_front: false,
                    space_newly_at_back: false,
                },
            ),
            (
                BeltId::new(1, 0),
                BeltAdvanceResult {
                    wake_at_tick: TICK_NEVER,
                    item_newly_at_front: true,
                    space_newly_at_back: false,
                },
            ),
        ];

        arrays.apply_advance_results(&results, 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0, 0)), 15);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1, 0)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 10);
    }

    #[test]
    fn classify_item_at_front_with_input_routes_to_endpoint_run() {
        use crate::logistics::MultiStack;

        // Belt with item at front (stalled) but has an input source.
        // Should be classified as NeedsEndpointRun so it can continue
        // pulling items from its source until completely full.
        let belt = Belt::with_state(
            ITEM_SIZE * 5, // 5 slots
            ITEM_SIZE,
            0,                                      // empty_space_front = 0 (item at front)
            ITEM_SIZE * 4,                          // empty_space_back = 4 slots free
            vec![(MultiStack::new(1, 1), None, 1)], // 1 item at front
        );

        let mut arrays = BeltSleepArrays::new();
        arrays.add();

        let belt_ids = vec![BeltId::new(0, 0)];
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &[belt],
            1,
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
            ITEM_SIZE * 5,
            ITEM_SIZE,
            0, // item at front
            ITEM_SIZE * 4,
            vec![(MultiStack::new(1, 1), None, 1)],
        );

        let mut arrays = BeltSleepArrays::new();
        arrays.add();

        let belt_ids = vec![BeltId::new(0, 0)];
        let mut result = BeltClassificationResult::default();
        arrays.classify_batch(
            &belt_ids,
            &[belt],
            1,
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
        arrays.add();
        arrays.add();
        arrays.wake(BeltId::new(0, 0), 100);
        arrays.wake(BeltId::new(1, 0), 200);

        arrays.set_sleeping_batch(&[BeltId::new(0, 0), BeltId::new(1, 0)], 50);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0, 0)), TICK_NEVER);
        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1, 0)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 50);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 50);
    }
}
