//! Unit tests for belt travel times at different speeds.
//!
//! These tests verify that items take the correct amount of time to travel
//! across belts of varying lengths and speeds. Belt speed represents how many
//! distance units items move per tick (up to ITEM_SIZE = 128).

use factory_core::logistics::{Belt, Stack};
use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_types::ITEM_SIZE;

/// Helper to create a test stack with a given item type
fn test_stack(item_type: u16) -> Stack {
    Stack::new(item_type, 1)
}

/// Helper to calculate expected travel time for an item to reach the front
fn expected_travel_ticks(belt_length: u32, belt_speed: u32) -> u64 {
    // Item needs to travel (belt_length - ITEM_SIZE) to reach the front
    let travel_distance = belt_length - ITEM_SIZE;
    (travel_distance.div_ceil(belt_speed)) as u64
}

#[test]
fn travel_time_multiple_items_speed_64() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    // Test multiple items on same belt don't affect each other's travel time
    let mut belt = Belt::new(ITEM_SIZE * 20, 64);

    // Add first item
    assert!(belt.add_item(test_stack(10)));

    // Run a few ticks
    belt.run_with_endpoints(
        5,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );

    // Add second item
    assert!(belt.add_item(test_stack(11)));

    // Calculate expected ticks for first item from start
    let expected_ticks_first = expected_travel_ticks(ITEM_SIZE * 20, 64);
    // First item has already traveled 5 ticks worth (5 * 64 = 320 units)
    // So it needs (expected_ticks_first - 5) more ticks
    let remaining_ticks_first = expected_ticks_first - 5;

    // Run until first item reaches front
    belt.run_with_endpoints(
        remaining_ticks_first,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt.empty_space_front(), 0, "First item should be at front");

    // Remove first item
    let removed = belt.remove_item().expect("first item available");
    assert_eq!(removed.item_type, 10);
    assert_eq!(removed.item_count, 1);

    // Second item should now take its expected time to reach front
    // It started 5 ticks after the first, plus the spacing
    let expected_ticks_second = expected_travel_ticks(ITEM_SIZE * 20, 64);

    // Second item needs to travel the full distance minus what it already traveled
    // It traveled during the 5 ticks after it was added, plus the ticks while first item finished
    let already_traveled_ticks = remaining_ticks_first;
    let remaining_ticks_second = expected_ticks_second - already_traveled_ticks;

    belt.run_with_endpoints(
        remaining_ticks_second,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(
        belt.empty_space_front(),
        0,
        "Second item should be at front"
    );
}

#[test]
fn travel_time_comparison_different_speeds() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    // Demonstrate that higher speed = faster travel time

    // Speed 1 belt
    let mut belt_slow = Belt::new(ITEM_SIZE * 10, 1);
    assert!(belt_slow.add_item(test_stack(1)));
    let ticks_slow = expected_travel_ticks(ITEM_SIZE * 10, 1);
    belt_slow.run_with_endpoints(
        ticks_slow,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt_slow.empty_space_front(), 0);

    // Speed 64 belt (64x faster)
    let mut belt_medium = Belt::new(ITEM_SIZE * 10, 64);
    assert!(belt_medium.add_item(test_stack(2)));
    let ticks_medium = expected_travel_ticks(ITEM_SIZE * 10, 64);
    belt_medium.run_with_endpoints(
        ticks_medium,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt_medium.empty_space_front(), 0);

    // Speed 128 belt (128x faster than speed 1)
    let mut belt_fast = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
    assert!(belt_fast.add_item(test_stack(3)));
    let ticks_fast = expected_travel_ticks(ITEM_SIZE * 10, ITEM_SIZE);
    belt_fast.run_with_endpoints(
        ticks_fast,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt_fast.empty_space_front(), 0);

    // Verify speed ratios
    assert_eq!(ticks_slow, 1152, "Slow belt should take 1152 ticks");
    assert_eq!(ticks_medium, 18, "Medium belt should take 18 ticks");
    assert_eq!(ticks_fast, 9, "Fast belt should take 9 ticks");

    // Verify that faster belts take less time
    assert!(ticks_fast < ticks_medium);
    assert!(ticks_medium < ticks_slow);
}

#[test]
fn travel_time_exact_calculations() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    // Test exact travel time calculations for various belt configurations

    struct TestCase {
        slots: u32,
        speed: u32,
        expected_ticks: u64,
    }

    let test_cases = [
        // Short belt, full speed
        TestCase {
            slots: 2,
            speed: ITEM_SIZE,
            expected_ticks: 1,
        },
        // Medium belt, full speed
        TestCase {
            slots: 5,
            speed: ITEM_SIZE,
            expected_ticks: 4,
        },
        // 10 slots at various speeds
        TestCase {
            slots: 10,
            speed: ITEM_SIZE,
            expected_ticks: 9,
        },
        TestCase {
            slots: 10,
            speed: 64,
            expected_ticks: 18,
        },
        TestCase {
            slots: 10,
            speed: 32,
            expected_ticks: 36,
        },
        TestCase {
            slots: 10,
            speed: 1,
            expected_ticks: 1152,
        },
        // Small belt at medium speed
        TestCase {
            slots: 3,
            speed: 64,
            expected_ticks: 4,
        },
        // Large belt, full speed
        TestCase {
            slots: 50,
            speed: ITEM_SIZE,
            expected_ticks: 49,
        },
        // Long belt, slowest speed (stress test)
        TestCase {
            slots: 100,
            speed: 1,
            expected_ticks: 12672,
        },
    ];

    for (idx, test_case) in test_cases.iter().enumerate() {
        let mut belt = Belt::new(ITEM_SIZE * test_case.slots, test_case.speed);
        assert!(belt.add_item(test_stack((idx + 1) as u16)));

        let expected = expected_travel_ticks(ITEM_SIZE * test_case.slots, test_case.speed);
        assert_eq!(
            expected, test_case.expected_ticks,
            "Test case {}: expected {} ticks but calculated {}",
            idx, test_case.expected_ticks, expected
        );

        // Run for expected ticks and verify item reaches front
        belt.run_with_endpoints(
            expected,
            factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
        );
        assert_eq!(
            belt.empty_space_front(),
            0,
            "Test case {}: item should be at front after {} ticks",
            idx,
            expected
        );
    }
}

#[test]
fn travel_time_with_item_removal() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    // Test that removing items doesn't affect travel time of remaining items
    let mut belt = Belt::new(ITEM_SIZE * 15, 64);

    // Add three items with spacing
    assert!(belt.add_item(test_stack(1)));
    belt.run_with_endpoints(
        3,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );

    assert!(belt.add_item(test_stack(2)));
    belt.run_with_endpoints(
        3,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );

    assert!(belt.add_item(test_stack(3)));

    // Calculate total time for first item
    let total_ticks = expected_travel_ticks(ITEM_SIZE * 15, 64);
    let already_traveled = 6; // 3 + 3 ticks
    let remaining_for_first = total_ticks - already_traveled;

    // Run until first item reaches front
    belt.run_with_endpoints(
        remaining_for_first,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt.empty_space_front(), 0);

    // Remove first item
    let removed = belt.remove_item().expect("first item available");
    assert_eq!(removed.item_type, 1);
    assert_eq!(removed.item_count, 1);

    // Second item should continue at same speed
    // It was added 3 ticks after first item, so needs 3 more ticks
    belt.run_with_endpoints(
        3,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(
        belt.empty_space_front(),
        0,
        "Second item should reach front"
    );

    let removed2 = belt.remove_item().expect("second item available");
    assert_eq!(removed2.item_type, 2);
    assert_eq!(removed2.item_count, 1);

    // Third item continues as expected
    belt.run_with_endpoints(
        3,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );
    assert_eq!(belt.empty_space_front(), 0, "Third item should reach front");
}
