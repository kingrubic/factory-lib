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

/// Tests that partial drain of a multi-item stack correctly updates `empty_space_back`.
///
/// Regression test: Previously, when draining part of a stack with multiplicity > 1,
/// the freed space wasn't being added to `empty_space_back`, causing invariant violations.
#[test]
fn partial_drain_updates_back_space() {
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
    let back_before = belt.empty_space_back();
    let item_count_before = belt.item_count();
    assert_eq!(item_count_before, 2, "should have 2 items at front");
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

    // Back space should have increased by ITEM_SIZE (the freed space)
    let back_after = belt.empty_space_back();
    assert_eq!(
        back_after,
        back_before + ITEM_SIZE,
        "back space should increase when partial drain frees space"
    );

    // Verify invariant holds: front + items + back = length
    let items_space = item_count_after as u32 * ITEM_SIZE;
    let total = belt.empty_space_front() + items_space + back_after;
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
#[test]
fn multiple_items_back_up_behind_stalled_front() {
    // Create a 10-slot belt
    let mut belt = belt_with_slots(10, ITEM_SIZE);
    // OutputItemBuffer can only hold one item type, so use same type for all items
    // Pre-fill with 10 items of type 42
    let mut input = OutputItemBuffer::new(100, 1, None);
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

    // Run belt with input but NO output - items will back up at front
    for _ in 0..50 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
    }

    // Should have items backed up on the belt
    let item_count = belt.item_count();
    assert!(
        item_count >= 1,
        "should have items backed up, got {}",
        item_count
    );

    // Front should have an item at distance 0
    assert_eq!(belt.empty_space_front(), 0, "should have item at front");

    let positions: Vec<_> = belt.item_positions().collect();
    assert_eq!(
        positions[0].distance_from_front, 0,
        "front item should be at distance 0"
    );
    assert_eq!(positions[0].item_type, 42, "should be item type 42");

    // The items will have merged into one entry with high multiplicity
    // Check that the total item count reflects backup
    let total_items: u32 = positions.iter().map(|p| p.multiplicity).sum();
    assert!(
        total_items >= 5,
        "should have at least 5 items backed up, got {}",
        total_items
    );

    // Since identical items merge, should have single entry with high multiplicity
    let entry_count = positions.len();
    assert_eq!(
        entry_count, 1,
        "identical items should merge into single entry"
    );
    assert_eq!(
        positions[0].multiplicity, item_count as u32,
        "multiplicity should equal total item count"
    );
    // Back space should be belt length minus occupied slots
    assert_eq!(
        belt.empty_space_back(),
        belt.length() - (item_count as u32 * ITEM_SIZE),
        "back space should be remaining unoccupied space"
    );

    belt.sanity_check();
}
