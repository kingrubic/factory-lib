//! Tests for the belt group_size HEAD/TAIL invariant.
//!
//! Belt only maintains accurate `group_size` on HEAD and TAIL items of a group.
//! Intermediate items retain stale values — they are never read during normal
//! operation, so clearing them would be wasted work (similar to how reading
//! uninitialized memory is meaningless). These tests verify that HEAD and TAIL
//! always reflect the true group size as items are added.

use factory_core::logistics::{Belt, OutputItemBuffer, Stack};
use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_types::ITEM_SIZE;

#[test]
fn test_group_size_intermediate_items() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);

    // Add first item (different type!)
    let stack1 = Stack::new(1, 1);
    assert!(belt.add_item(stack1));

    // Move belt one slot - now empty_space_back = ITEM_SIZE (spacing = 0)
    belt.run_with_endpoints(
        1,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );

    // Add second item (different type) - should create a group of 2
    let stack2 = Stack::new(2, 1);
    assert!(belt.add_item(stack2));

    // Move belt again
    belt.run_with_endpoints(
        1,
        factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
    );

    // Add third item (different type) - should create a group of 3
    let stack3 = Stack::new(3, 1);
    assert!(belt.add_item(stack3));

    // Check the invariant: HEAD and TAIL must have group_size=3 (intermediate can be stale)
    let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();

    assert_eq!(group_sizes[0], 3, "Head should have group_size=3");
    assert_eq!(group_sizes[2], 3, "Tail should have group_size=3");
    // group_sizes[1] (middle item) has a stale value — only HEAD and TAIL are maintained.
}

#[test]
fn test_group_size_after_many_additions() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    let mut belt = Belt::new(ITEM_SIZE * 50, ITEM_SIZE);

    // Add 10 DIFFERENT items with spacing = 0 to create a large group
    for i in 0..10 {
        let stack = Stack::new((i + 1) as u16, 1);
        assert!(belt.add_item(stack));

        // Move belt one slot to make empty_space_back = ITEM_SIZE (spacing = 0 for next item)
        belt.run_with_endpoints(
            1,
            factory_core::logistics::BeltEndpoints::disconnected(&config, &registry),
        );

        // Only HEAD and TAIL are maintained; intermediate values are stale
        let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
        let expected_group_size = (i + 1) as u32;
        let head_group_size = group_sizes[0];
        let tail_group_size = group_sizes[group_sizes.len() - 1];

        assert_eq!(
            head_group_size, expected_group_size,
            "Head should have group_size={}, but has group_size={}",
            expected_group_size, head_group_size
        );
        assert_eq!(
            tail_group_size, expected_group_size,
            "Tail should have group_size={}, but has group_size={}",
            expected_group_size, tail_group_size
        );
    }
}

#[test]
fn test_potential_underflow_with_stale_group_size() {
    let config = StackSizeConfig::default();
    let registry = SlotLimitConfigRegistry::new();
    // Verify that stale intermediate group_size values don't cause issues during belt operations
    use factory_core::logistics::BeltEndpoints;

    let mut belt = Belt::new(ITEM_SIZE * 50, ITEM_SIZE);

    // Build up a large group with different item types
    for i in 0..30 {
        let stack = Stack::new((i + 1) as u16, 1);
        assert!(belt.add_item(stack));
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config, &registry));
    }

    let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
    assert_eq!(group_sizes.len(), 30, "Should have 30 items");
    assert_eq!(group_sizes[0], 30, "Head should have group_size=30");
    assert_eq!(group_sizes[29], 30, "Tail should have group_size=30");

    // Now try to use append_stack_from_connection which uses tail group_size
    // If group_size is stale, this might cause issues
    let mut output_conn = OutputItemBuffer::new(100, 1, None);
    output_conn.inc_item_count(50, 5);

    // Try to pull items from connection into belt
    let endpoints = BeltEndpoints::new(Some(&mut output_conn), None, &config, &registry);
    belt.run_with_endpoints(10, endpoints);

    // Verify belt is still in a valid state
    let final_group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
    assert!(
        !final_group_sizes.is_empty(),
        "Belt should still have items"
    );
}
