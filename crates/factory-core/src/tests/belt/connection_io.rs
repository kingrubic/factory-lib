//! Integration tests for belt + connection buffer I/O.
//!
//! Tests belt behavior when connected to InputItemBuffer/OutputItemBuffer
//! endpoints: item placement, draining, stalling, and backup.

use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::{Belt, BeltEndpoints, InputItemBuffer, MultiStack, OutputItemBuffer, Stack};
use factory_types::ITEM_SIZE;

fn belt_with_slots(slots: u32, speed: u32) -> Belt {
    Belt::new(slots * ITEM_SIZE, speed)
}

fn sample_stack(item_type: u16) -> Stack {
    Stack::new(item_type, 1)
}

fn slot_distance(slots: u32) -> u32 {
    slots * ITEM_SIZE
}

// =========================================================================
// Drain invariant tests
// =========================================================================

/// Regression test: drain_to_output on an empty belt should not corrupt space invariants.
///
/// Previously, drain_to_output would modify empty_space_front and empty_space_back even
/// when the belt was empty, causing front + back to exceed belt length.
#[test]
fn empty_belt_drain_preserves_invariants() {
    let mut belt = belt_with_slots(30, ITEM_SIZE); // 30 slots at speed=ITEM_SIZE

    // Verify initial state: empty belt has front = back = length
    assert!(belt.is_empty());
    assert_eq!(belt.empty_space_front(), belt.length());
    assert_eq!(belt.empty_space_back(), belt.length());

    // Run the belt with an output connection (simulating drain_to_output path)
    let mut output = InputItemBuffer::new(10, None);
    belt.run_with_endpoints(
        1, // 1 tick of movement
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );

    // After running, empty belt should still have valid invariants
    assert!(belt.is_empty(), "belt should still be empty");
    assert_eq!(
        belt.empty_space_front(),
        belt.length(),
        "empty_space_front should equal length for empty belt"
    );
    assert_eq!(
        belt.empty_space_back(),
        belt.length(),
        "empty_space_back should equal length for empty belt"
    );

    // Also verify no items were transferred
    assert_eq!(output.buffered_item_count(), 0);
}

// =========================================================================
// Input connection placement tests
// =========================================================================

/// Verify that items from an input connection enter at the back of the belt.
#[test]
fn input_connection_places_items_at_back_not_front() {
    // Create a 10-slot belt with speed = ITEM_SIZE (1 slot per tick)
    let mut belt = belt_with_slots(10, ITEM_SIZE);
    let mut connection = OutputItemBuffer::new(10, 1, None);

    // Add items to the output buffer (simulating upstream factory output)
    assert!(connection.accept_multistack(&MultiStack::new(42, 1)));

    // Run one tick to pull items from connection onto belt
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
    );

    // Item should be on the belt
    assert_eq!(belt.item_count(), 1);

    // CRITICAL: Item should be at the BACK of the belt, not the front.
    // For a 10-slot belt with 1 item, empty_space_front should be 9 slots.
    // If the bug regresses (item at front), empty_space_front would be 0.
    assert_eq!(
        belt.empty_space_front(),
        slot_distance(9),
        "Item from connection should enter at back of belt (9 slots from front), \
         not teleport to front. If this fails, check append_stack_from_connection."
    );
    assert_eq!(belt.empty_space_back(), 0);

    // Verify item must travel the full distance to reach front
    // Run 8 more ticks - item should still not be at front
    for _ in 0..8 {
        belt.run_with_endpoints(1, BeltEndpoints::disconnected());
    }
    assert_eq!(belt.empty_space_front(), slot_distance(1));
    assert!(belt.peek_front_stack().is_none() || belt.empty_space_front() > 0);

    // Run 1 more tick - NOW item should be at front
    belt.run_with_endpoints(1, BeltEndpoints::disconnected());
    assert_eq!(belt.empty_space_front(), 0);
    assert_eq!(belt.peek_front_stack(), Some(Stack::new(42, 1)));

    belt.sanity_check();
}

/// Verify that `add_item` and input connection produce the same item placement.
#[test]
fn input_connection_matches_add_item_placement() {
    // Belt 1: add item via add_item
    let mut belt_add = belt_with_slots(10, ITEM_SIZE);
    assert!(belt_add.add_item(sample_stack(42)));

    // Belt 2: add item via input connection
    let mut belt_conn = belt_with_slots(10, ITEM_SIZE);
    let mut connection = OutputItemBuffer::new(10, 1, None);
    assert!(connection.accept_multistack(&MultiStack::new(42, 1)));
    belt_conn.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
    );

    // Both belts should have identical empty_space_front
    assert_eq!(
        belt_add.empty_space_front(),
        belt_conn.empty_space_front(),
        "add_item and input connection should place items at the same position"
    );
    assert_eq!(belt_add.empty_space_back(), belt_conn.empty_space_back());
    assert_eq!(belt_add.item_count(), belt_conn.item_count());
}

/// Tests that `append_stack_from_connection` correctly sets `empty_space_back = 0`
/// when adding an item to an empty belt.
///
/// Regression test: Previously, adding to an empty belt would leave `empty_space_back`
/// at its initial value (equal to belt length), violating the belt invariant.
#[test]
fn append_to_empty_belt_sets_back_space_to_zero() {
    // Create an empty belt
    let mut belt = belt_with_slots(5, ITEM_SIZE);

    // Initial state: empty belt has front = back = length
    assert_eq!(belt.empty_space_front(), belt.length());
    assert_eq!(belt.empty_space_back(), belt.length());

    // Add item via input connection (uses append_stack_from_connection internally)
    let mut connection = OutputItemBuffer::new(10, 1, None);
    assert!(connection.accept_multistack(&MultiStack::new(1, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
    );

    // After adding one item at the back:
    // - front space = length - ITEM_SIZE (item must travel to front)
    // - back space = 0 (item is at the back entrance)
    assert_eq!(belt.item_count(), 1, "should have 1 item");
    assert_eq!(
        belt.empty_space_front(),
        belt.length() - ITEM_SIZE,
        "front space should be length - item_size"
    );
    assert_eq!(
        belt.empty_space_back(),
        0,
        "back space should be 0 after adding item to empty belt"
    );

    // Verify invariant: front + items + back = length
    let total = belt.empty_space_front() + ITEM_SIZE + belt.empty_space_back();
    assert_eq!(total, belt.length(), "belt invariant violated");

    #[cfg(feature = "sanity-check")]
    belt.sanity_check();
}

/// Tests that partial drain of a multi-item stack correctly creates a front gap.
///
/// When one item is removed from a multi-stack at position 0, the freed space
/// goes to `empty_space_front` (creating a gap the next item must traverse),
/// matching the behavior of `pop_front_entry` for separate entries.
#[test]
fn partial_drain_updates_front_space() {
    // Create a belt with a multiplicity=2 stack at the front using with_state
    // Belt: 3 slots (384 length), item with mult=2 at front, 1 slot of back space
    let mut belt = Belt::with_state(
        slot_distance(3),                                        // length = 3 slots
        ITEM_SIZE,                                               // speed = 1 slot/tick
        0,         // empty_space_front = 0 (item at front)
        ITEM_SIZE, // empty_space_back = 1 slot
        vec![(MultiStack::with_multiplicity(1, 1, 2), None, 1)], // mult=2 item at front
    );

    // Verify initial state
    let front_before = belt.empty_space_front();
    let back_before = belt.empty_space_back();
    let item_count_before = belt.item_count();
    assert_eq!(item_count_before, 2, "should have 2 items at front");
    assert_eq!(front_before, 0, "item should be at front");
    assert_eq!(back_before, ITEM_SIZE, "should have 1 slot of back space");

    // Create an output that accepts only 1 item
    let mut output = InputItemBuffer::new(1, None);

    // Drain with 0 ticks of movement (item already at front, drains immediately)
    belt.run_with_endpoints(
        0, // No movement, just immediate drain
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );

    // Output should have received 1 item
    assert_eq!(output.buffered_item_count(), 1, "output should have 1 item");

    // Item count should have decreased
    let item_count_after = belt.item_count();
    assert_eq!(item_count_after, 1, "item count should decrease to 1");

    // Front space should have increased by ITEM_SIZE (gap for next item to traverse)
    let front_after = belt.empty_space_front();
    assert_eq!(
        front_after,
        front_before + ITEM_SIZE,
        "front space should increase when partial drain creates gap"
    );

    // Back space should be unchanged
    assert_eq!(
        belt.empty_space_back(),
        back_before,
        "back space should not change on partial drain"
    );

    // Verify invariant holds: front + items + back = length
    let items_space = item_count_after as u32 * ITEM_SIZE;
    let total = front_after + items_space + belt.empty_space_back();
    assert_eq!(
        total,
        belt.length(),
        "belt invariant violated after partial drain"
    );

    #[cfg(feature = "sanity-check")]
    belt.sanity_check();
}

// =========================================================================
// Belt stall / backup tests
// =========================================================================

/// Test that a belt with an output connection that rejects items stalls correctly.
#[test]
fn belt_stalls_when_output_full() {
    // Create a belt with 5 slots
    let mut belt = belt_with_slots(5, ITEM_SIZE);

    // Add an item and run it to the front
    assert!(belt.add_item(sample_stack(1)));
    for _ in 0..5 {
        belt.run_with_endpoints(1, BeltEndpoints::disconnected());
    }
    assert_eq!(belt.empty_space_front(), 0, "item should be at front");

    // Create a full output buffer (capacity 0 remaining)
    let mut output = InputItemBuffer::new(1, None);
    // Fill the buffer by accepting a stack directly
    assert!(BeltSink::accept_stack(&mut output, &MultiStack::new(99, 1)));
    assert_eq!(output.buffered_item_count(), 1);

    // Run belt with full output - item should not transfer
    let transferred = belt.run_with_endpoints(
        1,
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );

    // Belt should be stalled (item still at front)
    assert_eq!(belt.empty_space_front(), 0, "item should still be at front");
    assert_eq!(belt.item_count(), 1, "item should still be on belt");
    assert!(!transferred, "no items should have been transferred");

    // Output buffer should not have received the belt's item
    assert_eq!(output.buffered_item_count(), 1);

    belt.sanity_check();
}

/// Test that multiple items back up correctly when output is blocked.
///
/// At speed=ITEM_SIZE, items enter 1 per tick and advance toward the front.
/// With no output, items pile up at the front.
#[test]
fn multiple_items_back_up_behind_stalled_front() {
    // Create a 10-slot belt
    let mut belt = belt_with_slots(10, ITEM_SIZE);
    // OutputItemBuffer can only hold one item type, so use same type for all items
    // Pre-fill with 10 items of type 42
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    // Run belt with input but NO output - items will back up at front.
    // At speed=ITEM_SIZE, 1 item enters per tick. After 50 ticks, all 10 items
    // have entered and advanced toward the stalled front.
    for _ in 0..50 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
    }

    // Should have all 10 items backed up on the belt
    let item_count = belt.item_count();
    assert_eq!(item_count, 10, "all 10 items should be on belt");

    // Front should have an item at distance 0
    assert_eq!(belt.empty_space_front(), 0, "should have item at front");

    let positions: Vec<_> = belt.item_positions().collect();
    assert_eq!(
        positions[0].distance_from_front, 0,
        "front item should be at distance 0"
    );
    assert_eq!(positions[0].item_type, 42, "should be item type 42");

    // Check that the total item count reflects backup
    let total_items: u32 = positions.iter().map(|p| p.multiplicity).sum();
    assert_eq!(
        total_items, 10,
        "total items should be 10, got {}",
        total_items
    );

    // Back space should be belt length minus occupied slots
    assert_eq!(
        belt.empty_space_back(),
        belt.length() - (item_count as u32 * ITEM_SIZE),
        "back space should be remaining unoccupied space"
    );

    belt.sanity_check();
}

// =========================================================================
// Slow belt speed tests
// =========================================================================

/// Verify that partial drain of a multi-stack creates a front gap, so the next item
/// must travel ITEM_SIZE distance at belt speed before it can drain.
///
/// With speed=1, one item drains immediately (.max(1) for item at position 0),
/// then the next item needs 128 ticks to close the gap.
#[test]
fn slow_belt_output_respects_speed() {
    // 4-slot belt, speed=1, all 4 items packed at front as a multi-stack
    let mut belt = Belt::with_state(
        slot_distance(4), // length = 512
        1,                // speed = 1
        0,                // empty_space_front = 0 (item at front)
        0,                // empty_space_back = 0 (belt full)
        vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)],
    );

    let mut output = InputItemBuffer::new(10, None);

    // Tick 1: item at position 0 drains immediately via .max(1)
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );
    assert_eq!(
        output.buffered_item_count(),
        1,
        "first item should drain immediately"
    );
    // Next item must travel ITEM_SIZE to reach front
    assert!(
        belt.empty_space_front() > 0,
        "gap should exist after partial drain (got front={})",
        belt.empty_space_front()
    );

    // Run 126 more ticks (total 127): gap should not be fully closed yet
    for _ in 0..126 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
    }
    assert_eq!(
        output.buffered_item_count(),
        1,
        "only 1 item should have drained after 127 ticks at speed=1"
    );

    // Tick 128 closes the gap; tick 129 the item is at front and drains
    for _ in 0..2 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
    }
    assert_eq!(
        output.buffered_item_count(),
        2,
        "second item should drain after ~129 ticks at speed=1"
    );

    belt.sanity_check();
}

/// Verify that an empty belt with speed=1 does NOT fill all slots on the first tick.
/// The first item enters immediately (connection point has room), then subsequent
/// items enter at the rate of speed/ITEM_SIZE per tick.
#[test]
fn slow_belt_input_does_not_fill_instantly() {
    let mut belt = belt_with_slots(4, 1); // 4-slot belt, speed=1
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    // Tick 1: 1 immediate slot (back >= ITEM_SIZE) + 0 from distance. 1 item enters.
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        1,
        "1 item should enter immediately (connection point has room)"
    );

    // Belt is now non-empty. Back space grows at speed=1 per tick through
    // advancement. After 128 ticks, back = ITEM_SIZE → 1 more slot.
    for _ in 0..127 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
    }
    assert_eq!(
        belt.item_count(),
        1,
        "no second item yet after 127 more ticks (only 127 distance earned)"
    );

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        2,
        "second item enters after 128 ticks of advancement"
    );

    belt.sanity_check();
}

/// Verify that a half-speed belt (speed=64) creates the expected gap after
/// partial drain and drains the next item after 2 ticks.
#[test]
fn half_speed_belt_output() {
    let mut belt = Belt::with_state(
        slot_distance(4),
        64, // half speed
        0,
        0,
        vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)],
    );

    let mut output = InputItemBuffer::new(10, None);

    // Tick 1: item at front drains, gap opens
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );
    assert_eq!(output.buffered_item_count(), 1);
    assert!(belt.empty_space_front() > 0, "gap should exist");

    // Tick 2: 64 more distance closes gap halfway
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );
    assert_eq!(
        output.buffered_item_count(),
        1,
        "second item should NOT have drained after only 2 ticks at speed=64"
    );

    // Tick 3: 64 more distance fully closes gap (64+64+64=192 > 128), drain occurs
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
    );
    assert_eq!(
        output.buffered_item_count(),
        2,
        "second item should drain after 3 ticks at speed=64"
    );

    belt.sanity_check();
}

/// Verify that speed=ITEM_SIZE belts still work correctly (1 item per tick).
#[test]
fn normal_speed_belt_unaffected() {
    // Output: 4 items at front, speed=ITEM_SIZE
    let mut belt = Belt::with_state(
        slot_distance(4),
        ITEM_SIZE,
        0,
        0,
        vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)],
    );
    let mut output = InputItemBuffer::new(10, None);

    for tick in 1..=4u32 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
        assert_eq!(
            output.buffered_item_count(),
            tick as u16,
            "should drain 1 item per tick at full speed (tick {})",
            tick
        );
    }

    // Input: empty belt, speed=ITEM_SIZE
    // Tick 1: 1 immediate + 1 from distance = 2 items. Then 1/tick after.
    let mut belt = belt_with_slots(4, ITEM_SIZE);
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        2,
        "first tick: 1 immediate + 1 from distance = 2 items"
    );

    for tick in 2..=3u32 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        assert_eq!(
            belt.item_count(),
            (tick + 1) as usize,
            "should accept 1 item per tick at full speed (tick {})",
            tick
        );
    }

    assert_eq!(belt.item_count(), 4, "belt should be full after 3 ticks");
    belt.sanity_check();
}

/// Verify sub-ITEM_SIZE distance accumulates in `empty_space_back` across ticks
/// for non-empty belts.
///
/// After the first item enters (immediate slot), the belt is non-empty and back
/// space grows by `speed` per tick through advancement. At speed=1, it takes 128
/// ticks for the remainder to cross ITEM_SIZE and accept the next item. This test
/// runs tick-by-tick to confirm the fractional accumulation works.
#[test]
fn slow_belt_fractional_input_accumulates() {
    let mut belt = belt_with_slots(4, 1); // speed=1
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    // Tick 1: immediate slot, first item enters
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(belt.item_count(), 1);

    // Ticks 2–128 (127 more): back space grows by 1 each tick.
    // After 127 ticks, back = 127 < ITEM_SIZE → no second item yet.
    for _ in 0..127 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
    }
    assert_eq!(
        belt.item_count(),
        1,
        "127 distance < ITEM_SIZE, second item should not enter yet"
    );

    // Tick 129: back reaches 128 = ITEM_SIZE → second item enters
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        2,
        "back space crossed ITEM_SIZE, second item should enter"
    );

    // Repeat: 128 more ticks for the third item
    for _ in 0..127 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
    }
    assert_eq!(belt.item_count(), 2, "third item should not enter yet");

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        3,
        "third item enters after another 128 ticks"
    );

    belt.sanity_check();
}

/// Verify that lazy wake (multi-tick execution) correctly accumulates input slots.
#[test]
fn slow_belt_lazy_wake_input() {
    let mut belt = belt_with_slots(4, 1); // speed=1
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    // Single call with 256 ticks at speed=1:
    // 1 immediate + 256/128 = 1 + 2 = 3 items
    belt.run_with_endpoints(
        256,
        BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
    );
    assert_eq!(
        belt.item_count(),
        3,
        "should accept 3 items for 256 ticks at speed=1 (1 immediate + 2 earned)"
    );

    belt.sanity_check();
}

/// End-to-end: source buffer → slow belt → sink buffer.
/// Verify steady-state throughput matches speed/ITEM_SIZE.
///
/// First item enters immediately (connection point has room), then the belt
/// is non-empty and back space accumulates naturally through advancement.
#[test]
fn slow_belt_end_to_end() {
    let mut belt = belt_with_slots(4, 1); // speed=1
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 50)));
    let mut output = InputItemBuffer::new(100, None);

    // Run tick-by-tick. First item enters on tick 1 (immediate slot).
    // At speed=1: items enter every ~128 ticks, traverse 4 slots (4*128=512 ticks),
    // then drain. First drain around tick 513 (1 + 512).
    for _ in 0..700 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                Some(&mut output as &mut dyn BeltSink),
            ),
        );
    }

    // After 700 ticks at speed=1, at least 1 item should have made it through
    assert!(
        output.buffered_item_count() >= 1,
        "at least 1 item should have traversed the belt (got {})",
        output.buffered_item_count()
    );
    // But not too many — throughput is ~1 per 128 ticks
    assert!(
        output.buffered_item_count() <= 6,
        "throughput should be bounded by speed (got {})",
        output.buffered_item_count()
    );

    belt.sanity_check();
}
