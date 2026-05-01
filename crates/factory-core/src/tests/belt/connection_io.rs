//! Integration tests for belt + connection buffer I/O.
//!
//! Tests belt behavior when connected to InputItemBuffer/OutputItemBuffer
//! endpoints: item placement, draining, stalling, and backup.

use crate::logistics::belt_endpoints::{BeltEndpoints, SinkEndpoint};
use crate::logistics::buffer::BeltSource;
use crate::logistics::buffer::{BufferFilter, InputItemBuffer, OutputItemBuffer};
use crate::logistics::config::{SlotLimitConfig, StackSizeConfig};
use crate::logistics::{Belt, MultiStack, Stack};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, SlotLimitConfigId};

const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

/// Test helper: a `BeltSource` that returns pre-configured stacks of mixed types.
struct MultiTypeSource {
    items: Vec<MultiStack>,
}

impl BeltSource for MultiTypeSource {
    fn has_items(&self) -> bool {
        !self.items.is_empty()
    }

    fn pull_for_belt(&mut self, max_stacks: u32, _config: &StackSizeConfig) -> Vec<MultiStack> {
        let count = (max_stacks as usize).min(self.items.len());
        self.items.drain(0..count).collect()
    }
}

fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
    Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
}

fn sample_stack(item_type: u16) -> Stack {
    Stack::new(item_type, 1)
}

fn slot_distance(slots: u32) -> BeltDistance {
    (slots * ITEM_SIZE as u32) as BeltDistance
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
    let config = StackSizeConfig::default();

    let mut belt = belt_with_slots(30, ITEM_SIZE as BeltSpeed); // 30 slots at speed=ITEM_SIZE

    // Verify initial state: empty belt has front = back = length
    assert!(belt.is_empty());
    assert_eq!(belt.empty_space_front(), belt.length());
    assert_eq!(belt.empty_space_back(), belt.length());

    // Run the belt with an output connection (simulating drain_to_output path)
    let slot_limit = SlotLimitConfig::new(10);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));
    belt.run_with_endpoints(
        1, // 1 tick of movement
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    // Create a 10-slot belt with speed = ITEM_SIZE (1 slot per tick)
    let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
    let mut connection = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));

    // Add items to the output buffer (simulating upstream factory output)
    assert!(connection.accept_multistack(&MultiStack::new(42, 1), &slot_limit));

    // Run one tick to pull items from connection onto belt
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut connection as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
    }
    assert_eq!(belt.empty_space_front(), slot_distance(1));
    assert!(belt.peek_front_stack().is_none() || belt.empty_space_front() > 0);

    // Run 1 more tick - NOW item should be at front
    belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
    assert_eq!(belt.empty_space_front(), 0);
    assert_eq!(belt.peek_front_stack(), Some(Stack::new(42, 1)));

    belt.sanity_check();
}

/// Verify that `add_item` and input connection produce the same item placement.
#[test]
fn input_connection_matches_add_item_placement() {
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    // Belt 1: add item via add_item
    let mut belt_add = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
    assert!(belt_add.add_item(sample_stack(42)));

    // Belt 2: add item via input connection
    let mut belt_conn = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
    let mut connection = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(connection.accept_multistack(&MultiStack::new(42, 1), &slot_limit));
    belt_conn.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut connection as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    // Create an empty belt
    let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);

    // Initial state: empty belt has front = back = length
    assert_eq!(belt.empty_space_front(), belt.length());
    assert_eq!(belt.empty_space_back(), belt.length());

    // Add item via input connection (uses append_stack_from_connection internally)
    let mut connection = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(1));
    assert!(connection.accept_multistack(&MultiStack::new(1, 1), &slot_limit));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut connection as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );

    // After adding one item at the back:
    // - front space = length - ITEM_SIZE (item must travel to front)
    // - back space = 0 (item is at the back entrance)
    assert_eq!(belt.item_count(), 1, "should have 1 item");
    assert_eq!(
        belt.empty_space_front() as u32,
        belt.length() as u32 - ITEM_SIZE as u32,
        "front space should be length - item_size"
    );
    assert_eq!(
        belt.empty_space_back(),
        0,
        "back space should be 0 after adding item to empty belt"
    );

    // Verify invariant: front + items + back = length
    let total = belt.empty_space_front() as u32 + ITEM_SIZE as u32 + belt.empty_space_back() as u32;
    assert_eq!(total, belt.length() as u32, "belt invariant violated");

    #[cfg(feature = "sanity-check")]
    belt.sanity_check();
}

/// Regression test: empty-belt fast path can place multiple stacks in one run.
/// Front space must account for the full inserted block, not just the first stack.
#[test]
fn empty_belt_multi_stack_input_updates_front_space() {
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);
    let mut connection = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(1));
    assert!(connection.accept_multistack(&MultiStack::new(1, 2), &slot_limit));

    // On an empty belt with speed=ITEM_SIZE, one run allows 2 input slots
    // (immediate placement + one slot earned by movement).
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut connection as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );

    assert_eq!(belt.item_count(), 2, "should insert two items in one run");
    assert_eq!(
        belt.empty_space_front() as u32,
        belt.length() as u32 - (2 * ITEM_SIZE as u32),
        "front space should shrink by both inserted items"
    );
    assert_eq!(belt.empty_space_back(), 0);

    let total =
        belt.empty_space_front() as u32 + (2 * ITEM_SIZE as u32) + belt.empty_space_back() as u32;
    assert_eq!(total, belt.length() as u32, "belt invariant violated");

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
    let config = StackSizeConfig::default();

    // Create a belt with a multiplicity=2 stack at the front using with_state
    // Belt: 3 slots (384 length), item with mult=2 at front, 1 slot of back space
    let mut belt = Belt::with_state(
        slot_distance(3),                                     // length = 3 slots
        ITEM_SIZE as BeltSpeed,                               // speed = 1 slot/tick
        0,                         // empty_space_front = 0 (item at front)
        ITEM_SIZE as BeltDistance, // empty_space_back = 1 slot
        vec![(MultiStack::with_multiplicity(1, 1, 2), None)], // mult=2 item at front
    );

    // Verify initial state
    let front_before = belt.empty_space_front();
    let back_before = belt.empty_space_back();
    let item_count_before = belt.item_count();
    assert_eq!(item_count_before, 2, "should have 2 items at front");
    assert_eq!(front_before, 0, "item should be at front");
    assert_eq!(
        back_before, ITEM_SIZE as BeltDistance,
        "should have 1 slot of back space"
    );

    // Create an output that accepts only 1 item
    let slot_limit = SlotLimitConfig::new(1);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));

    // Drain with 0 ticks of movement (item already at front, drains immediately)
    belt.run_with_endpoints(
        0, // No movement, just immediate drain
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );

    // Output should have received 1 item
    assert_eq!(output.buffered_item_count(), 1, "output should have 1 item");

    // Item count should have decreased
    let item_count_after = belt.item_count();
    assert_eq!(item_count_after, 1, "item count should decrease to 1");

    // Front space should have increased by ITEM_SIZE (gap for next item to traverse)
    let front_after = belt.empty_space_front();
    assert_eq!(
        front_after as u32,
        front_before as u32 + ITEM_SIZE as u32,
        "front space should increase when partial drain creates gap"
    );

    // Back space should be unchanged
    assert_eq!(
        belt.empty_space_back(),
        back_before,
        "back space should not change on partial drain"
    );

    // Verify invariant holds: front + items + back = length
    let items_space = item_count_after as u32 * ITEM_SIZE as u32;
    let total = front_after as u32 + items_space + belt.empty_space_back() as u32;
    assert_eq!(
        total,
        belt.length() as u32,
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
    let config = StackSizeConfig::default();

    // Create a belt with 5 slots
    let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);

    // Add an item and run it to the front
    assert!(belt.add_item(sample_stack(1)));
    for _ in 0..5 {
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
    }
    assert_eq!(belt.empty_space_front(), 0, "item should be at front");

    // Create a full output buffer (capacity 0 remaining)
    let slot_limit = SlotLimitConfig::new(1);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));
    // Fill the buffer by accepting a stack directly
    assert!(output.accept_multistack(&MultiStack::new(1, 1), &slot_limit));
    assert_eq!(output.buffered_item_count(), 1);

    // Run belt with full output - item should not transfer
    let transferred = belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    // Create a 10-slot belt
    let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
    // OutputItemBuffer can only hold one item type, so use same type for all items
    // Pre-fill with 10 items of type 42
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10), &slot_limit));

    // Run belt with input but NO output - items will back up at front.
    // At speed=ITEM_SIZE, 1 item enters per tick. After 50 ticks, all 10 items
    // have entered and advanced toward the stalled front.
    for _ in 0..50 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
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
        belt.empty_space_back() as u32,
        belt.length() as u32 - (item_count as u32 * ITEM_SIZE as u32),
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
    let config = StackSizeConfig::default();

    // 4-slot belt, speed=1, all 4 items packed at front as a multi-stack
    let mut belt = Belt::with_state(
        slot_distance(4), // length = 512
        1,                // speed = 1
        0,                // empty_space_front = 0 (item at front)
        0,                // empty_space_back = 0 (belt full)
        vec![(MultiStack::with_multiplicity(1, 1, 4), None)],
    );

    let slot_limit = SlotLimitConfig::new(10);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));

    // Tick 1: item at position 0 drains immediately via .max(1)
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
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
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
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
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    let mut belt = belt_with_slots(4, 1); // 4-slot belt, speed=1
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10), &slot_limit));

    // Tick 1: 1 immediate slot (back >= ITEM_SIZE) + 0 from distance. 1 item enters.
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );
    }
    assert_eq!(
        belt.item_count(),
        1,
        "no second item yet after 127 more ticks (only 127 distance earned)"
    );

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
    let config = StackSizeConfig::default();

    let mut belt = Belt::with_state(
        slot_distance(4),
        64, // half speed
        0,
        0,
        vec![(MultiStack::with_multiplicity(1, 1, 4), None)],
    );

    let slot_limit = SlotLimitConfig::new(10);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));

    // Tick 1: item at front drains, gap opens
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );
    assert_eq!(output.buffered_item_count(), 1);
    assert!(belt.empty_space_front() > 0, "gap should exist");

    // Tick 2: 64 more distance closes gap halfway
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );
    assert_eq!(
        output.buffered_item_count(),
        1,
        "second item should NOT have drained after only 2 ticks at speed=64"
    );

    // Tick 3: 64 more distance fully closes gap (64+64+64=192 > 128), drain occurs
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            None,
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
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
    let config = StackSizeConfig::default();

    // Output: 4 items at front, speed=ITEM_SIZE
    let mut belt = Belt::with_state(
        slot_distance(4),
        ITEM_SIZE as BeltSpeed,
        0,
        0,
        vec![(MultiStack::with_multiplicity(1, 1, 4), None)],
    );
    let slot_limit = SlotLimitConfig::new(10);
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));

    for tick in 1..=4u32 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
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
    let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10), &slot_limit));

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    assert_eq!(
        belt.item_count(),
        2,
        "first tick: 1 immediate + 1 from distance = 2 items"
    );

    for tick in 2..=3u32 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    let mut belt = belt_with_slots(4, 1); // speed=1
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10), &slot_limit));

    // Tick 1: immediate slot, first item enters
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    assert_eq!(belt.item_count(), 1);

    // Ticks 2–128 (127 more): back space grows by 1 each tick.
    // After 127 ticks, back = 127 < ITEM_SIZE → no second item yet.
    for _ in 0..127 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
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
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );
    }
    assert_eq!(belt.item_count(), 2, "third item should not enter yet");

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(10);

    let mut belt = belt_with_slots(4, 1); // speed=1
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10), &slot_limit));

    // Single call with 256 ticks at speed=1:
    // 1 immediate + 256/128 = 1 + 2 = 3 items
    belt.run_with_endpoints(
        256,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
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
    let config = StackSizeConfig::default();

    let mut belt = belt_with_slots(4, 1); // speed=1
    let slot_limit = SlotLimitConfig::new(100);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 50), &slot_limit));
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(42));

    // Run tick-by-tick. First item enters on tick 1 (immediate slot).
    // At speed=1: items enter every ~128 ticks, traverse 4 slots (4*128=512 ticks),
    // then drain. First drain around tick 513 (1 + 512).
    for _ in 0..700 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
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

// =========================================================================
// Throughput and end-to-end pipeline tests
// =========================================================================

/// Verify that a full-speed belt reaches theoretical maximum throughput of 1 item/tick
/// in steady state.
///
/// Source → 10-slot belt (speed=ITEM_SIZE) → sink. The belt acts as a pipeline:
/// first 8 ticks prime it, then items drain at exactly 1 per tick.
///
/// Timing: tick 1 places 2 items at the back (1 immediate + 1 earned from distance),
/// so the leading item starts at 8 slots from the front. Ticks 2–8 each close 1 slot
/// of gap and add 1 more item. On tick 9 the gap closes and the first item drains
/// via the `.max(1)` rule (item at position 0 always exits).
#[test]
fn steady_state_throughput_full_speed() {
    let config = StackSizeConfig::default();

    let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
    let slot_limit = SlotLimitConfig::new(200);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 150), &slot_limit));
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(42));

    // Prime phase: ticks 1–8 fill the belt, no item has reached the front yet.
    // Tick 1: 2 items enter (1 immediate + 1 from distance). front = 8 slots.
    // Ticks 2–8: 1 item enters per tick, gap closes by 1 slot per tick.
    for tick in 1..=8u64 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(
            output.buffered_item_count(),
            0,
            "no items should drain during prime phase (tick {})",
            tick
        );
    }

    // Belt should have 9 items after prime. It never reaches 10 because once the
    // first item reaches the front, drain and fill happen simultaneously — one slot
    // is always "in transit" between the drain at front and the fill at back.
    assert_eq!(
        belt.item_count(),
        9,
        "belt should have 9 items after prime phase"
    );

    // Steady state: each tick drains 1 item from front, accepts 1 at back.
    // First drain happens on tick 9. Belt stays at 9 items.
    for tick in 9..=100u64 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        let expected_drained = (tick - 8) as u16;
        assert_eq!(
            output.buffered_item_count(),
            expected_drained,
            "should drain exactly 1 item/tick in steady state (tick {})",
            tick
        );
        assert_eq!(
            belt.item_count(),
            9,
            "belt should stay at 9 items during steady state (tick {})",
            tick
        );
    }

    belt.sanity_check();
}

/// Verify that a slow belt (speed=1) reaches theoretical throughput of 1 item per
/// 128 ticks in steady state.
///
/// Source → 4-slot belt (speed=1) → sink. First item enters on tick 1 (immediate),
/// placed 3 slots from the front. Traversal: 3 × 128 = 384 ticks. First drain
/// around tick 385. Subsequent drains every ~128 ticks.
#[test]
fn steady_state_throughput_slow_belt() {
    let config = StackSizeConfig::default();

    let mut belt = belt_with_slots(4, 1);
    let slot_limit = SlotLimitConfig::new(200);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 100), &slot_limit));
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(42));

    let mut total_ticks = 0u64;

    // Prime: first item enters on tick 1 (immediate) at empty_space_front = 3*ITEM_SIZE.
    // At speed=1, gap closes by 1 per tick. Traversal: 3*128 = 384 ticks.
    // No drain should happen during first 384 ticks.
    for _ in 0..384 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        total_ticks += 1;
    }
    assert_eq!(
        output.buffered_item_count(),
        0,
        "no drain during traversal (384 ticks)"
    );

    // The item should now be at the front (or within 1 tick of it).
    // Run 1 more tick to ensure the first drain.
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );
    total_ticks += 1;
    assert_eq!(
        output.buffered_item_count(),
        1,
        "first item should drain after traversal"
    );

    // Now run to 1500 ticks total and verify steady-state throughput.
    // Expected additional drains: (1500 - 385) / 128 ≈ 8.7 → ~8 more drains.
    // Total expected: 1 + ~8 = ~9.
    while total_ticks < 1500 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        total_ticks += 1;
    }

    let drained = output.buffered_item_count();
    // Throughput: 1 per 128 ticks after prime. (1500 - 385) / 128 ≈ 8.7 + 1 prime = ~9-10.
    assert!(
        (8..=10).contains(&drained),
        "expected 8-10 items after 1500 ticks at speed=1 (got {})",
        drained
    );

    belt.sanity_check();
}

// =========================================================================
// Edge case tests
// =========================================================================

/// Verify that a minimum-size belt (1 slot, length=ITEM_SIZE) works as a passthrough
/// without panics or space calculation underflows.
#[test]
fn one_slot_belt_passthrough() {
    let config = StackSizeConfig::default();

    let mut belt = belt_with_slots(1, ITEM_SIZE as BeltSpeed);
    let slot_limit = SlotLimitConfig::new(100);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(42));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 30), &slot_limit));
    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(42));

    // Tick 1: item enters empty belt. On a 1-slot belt, the item is immediately at
    // the front (empty_space_front = length - ITEM_SIZE = 0).
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );
    // The drain phase runs before input phase. On tick 1 the belt starts empty,
    // so nothing drains. Then input places 1 item.
    assert_eq!(
        output.buffered_item_count(),
        0,
        "nothing to drain on tick 1 (belt was empty)"
    );
    assert_eq!(belt.item_count(), 1, "first item should enter");
    assert_eq!(belt.empty_space_front(), 0, "item at front on 1-slot belt");

    // Tick 2: drain the item at front, then accept a new one.
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );
    assert_eq!(
        output.buffered_item_count(),
        1,
        "first item should drain on tick 2"
    );
    assert_eq!(belt.item_count(), 1, "next item should have entered");

    // Run 18 more ticks: should maintain 1 drain per tick.
    for tick in 3..=20u64 {
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(
            output.buffered_item_count(),
            (tick - 1) as u16,
            "should drain 1 item/tick on 1-slot belt (tick {})",
            tick
        );
    }

    belt.sanity_check();
}

/// Verify that drain and fill happen in the same tick when both endpoints are active.
///
/// Pre-populated belt has items backed up at front with exactly 1 free slot at the
/// back. After one tick with both endpoints: the front item drains AND a new item
/// enters at the back.
#[test]
fn simultaneous_io_drains_and_fills() {
    let config = StackSizeConfig::default();

    // 4-slot belt with 3 items packed at front (all same type, multiplicity=3),
    // 1 empty slot at back.
    let mut belt = Belt::with_state(
        slot_distance(4),
        ITEM_SIZE as BeltSpeed,
        0,                // item at front
        slot_distance(1), // 1 empty slot at back
        vec![(MultiStack::with_multiplicity(1, 1, 3), None)],
    );
    assert_eq!(belt.item_count(), 3);

    // Source: different item type so we can distinguish new from existing
    let slot_limit = SlotLimitConfig::new(10);
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(99));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(99, 1, 5), &slot_limit));

    let mut output = InputItemBuffer::new(TEST_CONFIG_ID, BufferFilter::Typed(1));

    // 1 tick: drain front item, advance remaining, fill from back
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::ItemBuffer {
                buffer: &mut output,
                config: &slot_limit,
            },
            &config,
        ),
    );

    // Front item (type 1) should have drained
    assert_eq!(output.buffered_item_count(), 1, "front item should drain");

    // New item (type 99) should have entered at back
    let positions: Vec<_> = belt.item_positions().collect();
    let has_new_item = positions.iter().any(|p| p.item_type == 99);
    assert!(has_new_item, "new item should have entered at back");

    // Total items: 3 - 1 drained + 1 new = 3
    assert_eq!(
        belt.item_count(),
        3,
        "item count should stay at 3 (1 out, 1 in)"
    );

    belt.sanity_check();
}

/// Verify that a nearly-full belt accepts exactly one more item and no more.
///
/// Uses `with_state` to construct a belt with 9 items and exactly 1 free slot at the
/// back, then verifies only 1 item is pulled from the source.
#[test]
fn nearly_full_belt_accepts_exactly_one() {
    let config = StackSizeConfig::default();
    let slot_limit = SlotLimitConfig::new(100);

    // 10-slot belt, 9 items packed at front, 1 slot free at back.
    let mut belt = Belt::with_state(
        slot_distance(10),
        ITEM_SIZE as BeltSpeed,
        0,                // item at front
        slot_distance(1), // 1 empty slot at back
        vec![(MultiStack::with_multiplicity(1, 1, 9), None)],
    );
    assert_eq!(belt.item_count(), 9);

    // Source has 50 items of a different type
    let mut input = OutputItemBuffer::new(TEST_CONFIG_ID, 1, BufferFilter::Typed(2));
    assert!(input.accept_multistack(&MultiStack::with_multiplicity(2, 1, 50), &slot_limit));

    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );

    assert_eq!(
        belt.item_count(),
        10,
        "belt should accept exactly 1 more item to reach capacity"
    );

    // Source should retain remaining items
    assert!(input.has_items(), "source should still have items");

    belt.sanity_check();
}

/// Verify that multiple different stack types from a source are placed correctly.
///
/// The first new stack should have a gap from the existing tail; subsequent stacks
/// should be placed adjacent (gap=0). Uses multiplicity=1 stacks to avoid the
/// complication of multi-item stacks consuming more slots than requested.
#[test]
fn mixed_stacks_from_source_placed_correctly() {
    let config = StackSizeConfig::default();

    // 10-slot belt with 1 item at the front (6 slots of back space after advancing).
    // Use with_state to set up a belt with an item partway through.
    let mut belt = Belt::with_state(
        slot_distance(10),
        ITEM_SIZE as BeltSpeed,
        slot_distance(3), // item is 3 slots from front
        slot_distance(6), // 6 slots of back space (room for our 3 items)
        vec![(MultiStack::new(99, 1), None)],
    );
    assert_eq!(belt.item_count(), 1);

    // Source provides 3 items of mixed types: A, A, B (all multiplicity=1)
    let mut source = MultiTypeSource {
        items: vec![
            MultiStack::new(1, 1), // A
            MultiStack::new(1, 1), // A
            MultiStack::new(2, 1), // B
        ],
    };

    // Run 1 tick to pull items
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut source as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );

    // Should have 4 items total: 1 existing + 2 A + 1 B
    assert_eq!(belt.item_count(), 4, "should have 4 items total");

    // Verify item types via positions (front to back order)
    let positions: Vec<_> = belt.item_positions().collect();
    let types: Vec<u16> = positions.iter().map(|p| p.item_type).collect();

    // Original item (99) is toward front, then A, A, B at back
    assert_eq!(types[0], 99, "original item should be at front");

    // The two A items and one B item should all be present
    let a_count = types.iter().filter(|&&t| t == 1).count();
    let b_count = types.iter().filter(|&&t| t == 2).count();
    assert_eq!(a_count, 2, "should have 2 type-A items");
    assert_eq!(b_count, 1, "should have 1 type-B item");

    // B should be behind the A items (closer to back = larger distance_from_front)
    let last_a_pos = positions
        .iter()
        .filter(|p| p.item_type == 1)
        .map(|p| p.distance_from_front)
        .max()
        .unwrap();
    let b_pos = positions
        .iter()
        .find(|p| p.item_type == 2)
        .unwrap()
        .distance_from_front;
    assert!(
        b_pos > last_a_pos,
        "B should be behind A items (B at {}, last A at {})",
        b_pos,
        last_a_pos
    );

    // Items pulled from source should be contiguous (no gap between A and B)
    assert_eq!(
        b_pos - last_a_pos,
        ITEM_SIZE as BeltDistance,
        "B should be exactly ITEM_SIZE behind last A (adjacent)"
    );

    // Back space should be 0 (items placed at back entrance)
    assert_eq!(belt.empty_space_back(), 0, "back space should be 0");

    // Source should be empty
    assert!(!source.has_items(), "source should be fully consumed");

    belt.sanity_check();
}
