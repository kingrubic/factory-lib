//! Belt structural-mutation lifecycle tests requiring `pub(crate)` access.
//!
//! Each test exercises a structural change (extend/shrink/dangling) followed
//! by a manual `wake_belt` to force the belt onto the run schedule, then
//! ticks the segment to verify post-mutation execution stays sound. The
//! `wake_belt` primitive is `pub(crate)` on `SegmentMutation` (test-only
//! scheduling kick), which is why these live here rather than in the
//! external `tests/` crate.

use crate::logistics::{SlotLimitConfigRegistry, Stack, StackSizeConfig};
use crate::world::Segment;
use crate::world::mutation::{BeltEnd, BuilderBeltEndpointRef, BuilderPendingEdgeSpec};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE};

/// Test-local helper: empty segment with no entities.
fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

/// Test-local helper: tick the segment N times. Replaces `run_segment_checked`
/// from the external test crate's `common`; the FIFO-order overlay isn't
/// needed for these structural-mutation tests (each asserts on its own
/// post-tick invariants).
fn run_segment(segment: &mut Segment, ticks: u32) {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    for _ in 0..ticks {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
    }
}

/// A fully disconnected belt with items can be ticked without panicking,
/// and items remain on the belt (nowhere to go).
#[test]
fn dangling_belt_ticks_without_panic() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }

    run_segment(&mut segment, 20);

    // Item should still be on the belt (stalled at front, no output)
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);
}

/// After extending a belt, ticking should work correctly with items still
/// on the belt (stalled at front).
#[test]
fn extend_belt_then_tick() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    let mut mutation = segment.begin_mutation();
    mutation.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
    mutation.commit_default().unwrap();

    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 6
    );

    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    run_segment(&mut segment, 10);

    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);
}

/// After shrinking a belt (displacing some items), ticking should work correctly.
#[test]
fn shrink_belt_then_tick() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 6,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
    let result = mutation.commit_default().unwrap();

    assert!(!result.belt_modifications.is_empty());
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 4
    );

    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    run_segment(&mut segment, 10);
}

/// Shrinking through multiple items displaces them correctly while preserving others.
#[test]
fn shrink_displaces_multiple_items() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 8,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add item, wake belt, advance, add another, repeat to spread items across belt
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(2, 1)));
    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(3, 1)));

    let items_before = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(items_before, 3, "Should have 3 items on belt");

    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 3);
    let result = mutation.commit_default().unwrap();

    let total_displaced: u32 = result.belt_modifications[0]
        .displaced_items
        .iter()
        .map(|ms| ms.multiplicity as u32)
        .sum();

    let items_after = segment.belts()[belt_id.idx()].item_count();

    assert_eq!(
        items_after as u32 + total_displaced,
        items_before as u32,
        "No items should be lost: {items_after} on belt + {total_displaced} displaced != {items_before} original"
    );

    assert!(
        total_displaced >= 1,
        "Expected at least 1 displaced item, got {total_displaced}"
    );

    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 5
    );

    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    run_segment(&mut segment, 5);
}

/// Shrinking from the front displaces items that are at the front of the belt.
#[test]
fn shrink_from_front_displaces_items() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 6,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }

    // Run belt until item reaches the front (stalls there since no output)
    run_segment(&mut segment, 10);

    let items_before = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(
        items_before, 1,
        "Item should still be on belt (stalled at front)"
    );

    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Front, ITEM_SIZE as BeltDistance * 2);
    let result = mutation.commit_default().unwrap();

    let total_displaced: u32 = result.belt_modifications[0]
        .displaced_items
        .iter()
        .map(|ms| ms.multiplicity as u32)
        .sum();

    assert!(
        total_displaced > 0,
        "Expected displaced items when shrinking from front where items are queued"
    );

    let items_after = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(
        items_after as u32 + total_displaced,
        items_before as u32,
        "No items should be lost: {items_after} on belt + {total_displaced} displaced != {items_before} original"
    );

    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    run_segment(&mut segment, 5);
}
