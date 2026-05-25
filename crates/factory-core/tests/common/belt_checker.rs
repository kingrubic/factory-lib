//! Belt FIFO consumption invariant checker.
//!
//! Verifies that belt items are only consumed from the front and added at the
//! back between ticks. The retained items in the middle must preserve their
//! exact order and identity.
//!
//! ## Usage
//!
//! Replace `for _ in 0..N { tick_core(&mut universe); }` with:
//! ```ignore
//! run_checked(&mut universe, segment_id, N);
//! ```
//!
//! For multi-phase tests that need interleaved assertions:
//! ```ignore
//! let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
//! for _ in 0..30 {
//!     tick_core(&mut universe);
//!     checker.verify_world(&universe);
//! }
//! // ... assertions ...
//! for _ in 0..100 {
//!     tick_core(&mut universe);
//!     checker.verify_world(&universe);
//! }
//! ```

use super::tick_core;
use factory_core::logistics::Belt;
use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::power::PowerNetwork;
use factory_core::world::{Segment, Universe};
use factory_types::{ItemType, SegmentId};

// =========================================================================
// Core Types
// =========================================================================

/// Tracks belt item ordering across ticks to verify the FIFO consumption
/// invariant: items are only removed from the front and added at the back.
pub struct BeltOrderChecker {
    segment_ids: Vec<SegmentId>,
    /// Per-segment, per-belt snapshot state.
    segments: Vec<Vec<BeltSnapshot>>,
}

struct BeltSnapshot {
    /// Expanded item sequence from front to back: (item_type, item_count) per
    /// individual stack (multiplicity expanded).
    items: Vec<(ItemType, u16)>,
    run_gen: u64,
    direct_access_gen: u64,
}

// =========================================================================
// Construction
// =========================================================================

impl BeltOrderChecker {
    /// Snapshot all belts in a segment.
    pub fn from_segment(segment: &Segment) -> Self {
        let snapshots = snapshot_segment(segment);
        Self {
            segment_ids: vec![],
            segments: vec![snapshots],
        }
    }

    /// Snapshot all belts across the given segments in a universe.
    pub fn from_world(universe: &Universe, segment_ids: &[SegmentId]) -> Self {
        let segments = segment_ids
            .iter()
            .map(|&id| {
                let seg = universe.segment(id).expect("segment should exist");
                let guard = seg.lock().expect("segment lock");
                snapshot_segment(&guard)
            })
            .collect();
        Self {
            segment_ids: segment_ids.to_vec(),
            segments,
        }
    }

    // =====================================================================
    // Verification
    // =====================================================================

    /// Verify FIFO invariant for all belts in a segment, then update snapshots.
    pub fn verify_segment(&mut self, segment: &Segment) {
        verify_belts(&mut self.segments[0], segment);
    }

    /// Verify FIFO invariant for all tracked segments in a universe, then update.
    pub fn verify_world(&mut self, universe: &Universe) {
        for (i, &seg_id) in self.segment_ids.iter().enumerate() {
            let seg = universe.segment(seg_id).expect("segment should exist");
            let guard = seg.lock().expect("segment lock");
            verify_belts(&mut self.segments[i], &guard);
        }
    }

    // =====================================================================
    // Reset (after mutations that add/remove belts)
    // =====================================================================

    /// Re-snapshot a segment after mutations that add or remove belts.
    pub fn reset_from_segment(&mut self, segment: &Segment) {
        self.segments[0] = snapshot_segment(segment);
    }

    /// Re-snapshot all tracked segments after mutations.
    pub fn reset_from_world(&mut self, universe: &Universe) {
        for (i, &seg_id) in self.segment_ids.iter().enumerate() {
            let seg = universe.segment(seg_id).expect("segment should exist");
            let guard = seg.lock().expect("segment lock");
            self.segments[i] = snapshot_segment(&guard);
        }
    }
}

// =========================================================================
// Internal Helpers
// =========================================================================

fn snapshot_segment(segment: &Segment) -> Vec<BeltSnapshot> {
    segment
        .belts()
        .iter()
        .map(|belt| BeltSnapshot {
            items: expand_belt_items(belt),
            run_gen: belt.run_gen(),
            direct_access_gen: belt.direct_access_gen(),
        })
        .collect()
}

/// Expand `item_positions()` into individual `(item_type, item_count)` entries,
/// one per stack (multiplicity expanded). Front-to-back order.
fn expand_belt_items(belt: &Belt) -> Vec<(ItemType, u16)> {
    belt.item_positions()
        .flat_map(|pos| {
            std::iter::repeat_n((pos.item_type, pos.item_count), pos.multiplicity as usize)
        })
        .collect()
}

fn verify_belts(snapshots: &mut Vec<BeltSnapshot>, segment: &Segment) {
    let belts = segment.belts();

    // Handle belt count changes (mutations added/removed belts).
    if belts.len() != snapshots.len() {
        *snapshots = snapshot_segment(segment);
        return;
    }

    for (belt_idx, belt) in belts.iter().enumerate() {
        let snap = &mut snapshots[belt_idx];

        // Skip belts that didn't run this tick.
        let current_run_gen = belt.run_gen();
        if current_run_gen == snap.run_gen {
            continue;
        }

        // Direct access detected — reset snapshot, don't verify.
        let current_direct_gen = belt.direct_access_gen();
        if current_direct_gen != snap.direct_access_gen {
            snap.items = expand_belt_items(belt);
            snap.run_gen = current_run_gen;
            snap.direct_access_gen = current_direct_gen;
            continue;
        }

        let front_consumed = belt.last_run_front_consumed() as usize;
        let back_added = belt.last_run_back_added() as usize;
        let current_items = expand_belt_items(belt);
        let old_items = &snap.items;

        // Verify item count consistency.
        let expected_len = old_items.len() - front_consumed + back_added;
        assert_eq!(
            current_items.len(),
            expected_len,
            "Belt {belt_idx} FIFO count mismatch: had {}, consumed {front_consumed} from front, \
             added {back_added} to back, expected {expected_len} but got {}",
            old_items.len(),
            current_items.len(),
        );

        // Verify retained items are preserved in order.
        let retained = old_items.len() - front_consumed;
        for j in 0..retained {
            let old = old_items[front_consumed + j];
            let new = current_items[j];
            assert_eq!(
                old, new,
                "Belt {belt_idx} FIFO order violation at retained position {j}: \
                 expected ({}, {}) but got ({}, {}). \
                 front_consumed={front_consumed}, back_added={back_added}",
                old.0, old.1, new.0, new.1,
            );
        }

        // Update snapshot.
        snap.items = current_items;
        snap.run_gen = current_run_gen;
        snap.direct_access_gen = current_direct_gen;
    }
}

// =========================================================================
// Convenience Free Functions
// =========================================================================

/// Run `ticks` simulation steps on a universe, verifying belt FIFO invariant
/// each tick for the given segment. Drives the closed-tick seams via
/// [`tick_core`] — drone-free; the spatial-side counterpart in
/// `crates/factory-spatial/tests/common/belt_checker.rs` keeps the
/// `&mut SpatialSim` argument for the relocated drone-aware tests.
pub fn run_checked(universe: &mut Universe, segment_id: SegmentId, ticks: u32) {
    let mut checker = BeltOrderChecker::from_world(universe, &[segment_id]);
    for _ in 0..ticks {
        tick_core(universe);
        checker.verify_world(universe);
    }
}

/// Run `ticks` simulation steps on a universe, verifying belt FIFO invariant
/// each tick for multiple segments.
pub fn run_checked_multi(universe: &mut Universe, segment_ids: &[SegmentId], ticks: u32) {
    let mut checker = BeltOrderChecker::from_world(universe, segment_ids);
    for _ in 0..ticks {
        tick_core(universe);
        checker.verify_world(universe);
    }
}

/// Run `ticks` simulation steps on a segment directly, verifying belt FIFO
/// invariant each tick.
pub fn run_segment_checked(segment: &mut Segment, networks: &[&PowerNetwork], ticks: u32) {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut checker = BeltOrderChecker::from_segment(segment);
    for _ in 0..ticks {
        segment.prepare_sync_bitmaps();
        segment.run(networks, &config, &registry);
        checker.verify_segment(segment);
    }
}
