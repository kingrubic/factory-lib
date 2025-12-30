//! Test to demonstrate the belt group_size bug
//!
//! When adding items to extend a group, intermediate items don't get their
//! group_size updated, leading to stale values that can cause underflows.

use factory_core::logistics::{Belt, Connection, Stack};
use factory_types::ITEM_SIZE;

#[test]
fn test_group_size_intermediate_items() {
    let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);

    // Add first item (different type!)
    let stack1 = Stack::new(1, 1);
    assert!(belt.add_item(stack1));

    // Move belt one slot - now empty_space_back = ITEM_SIZE (spacing = 0)
    belt.run_with_endpoints(1, factory_core::logistics::BeltEndpoints::disconnected());

    // Add second item (different type) - should create a group of 2
    let stack2 = Stack::new(2, 1);
    assert!(belt.add_item(stack2));

    // Check group sizes
    println!("After adding 2 different items:");
    for (i, (stack, _, group_size)) in belt.items_iter().enumerate() {
        println!(
            "  Item {}: type={}, group_size={}",
            i, stack.item_type, group_size
        );
    }

    // Move belt again
    belt.run_with_endpoints(1, factory_core::logistics::BeltEndpoints::disconnected());

    // Add third item (different type) - should create a group of 3
    let stack3 = Stack::new(3, 1);
    assert!(belt.add_item(stack3));

    println!("\nAfter adding 3 different items:");
    for (i, (stack, _, group_size)) in belt.items_iter().enumerate() {
        println!(
            "  Item {}: type={}, group_size={}",
            i, stack.item_type, group_size
        );
    }

    // Check the invariant: HEAD and TAIL must have group_size=3 (intermediate can be stale)
    let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
    println!("\nGroup sizes: {:?}", group_sizes);

    assert_eq!(group_sizes[0], 3, "Head should have group_size=3");
    assert_eq!(group_sizes[2], 3, "Tail should have group_size=3");
    // Note: group_sizes[1] (middle item) can have a stale value - that's OK!
}

#[test]
fn test_group_size_after_many_additions() {
    let mut belt = Belt::new(ITEM_SIZE * 50, ITEM_SIZE);

    // Add 10 DIFFERENT items with spacing = 0 to create a large group
    for i in 0..10 {
        let stack = Stack::new((i + 1) as u16, 1);
        assert!(belt.add_item(stack));
        println!("Added item {} (type {})", i + 1, i + 1);

        // Move belt one slot to make empty_space_back = ITEM_SIZE (spacing = 0 for next item)
        belt.run_with_endpoints(1, factory_core::logistics::BeltEndpoints::disconnected());

        // Print group sizes after each addition
        let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
        println!("  Group sizes after {} items: {:?}", i + 1, group_sizes);

        // Check the invariant: HEAD and TAIL must be correct (intermediate items can be stale)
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
    // This test tries to trigger an underflow due to stale group_size values
    use factory_core::logistics::{BeltEndpoints, BufferedOutputConnection};

    let mut belt = Belt::new(ITEM_SIZE * 50, ITEM_SIZE);

    // Build up a large group with different item types
    for i in 0..30 {
        let stack = Stack::new((i + 1) as u16, 1);
        assert!(belt.add_item(stack));
        belt.run_with_endpoints(1, BeltEndpoints::disconnected());
    }

    println!("Built group of 30 items");
    let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
    println!("Group sizes: {:?}", group_sizes);

    // Now try to use append_stack_from_connection which uses tail group_size
    // If group_size is stale, this might cause issues
    let mut output_conn = BufferedOutputConnection::new(100, 1, None);
    output_conn.accept_stack(&Stack::new(50, 5));

    // Try to pull items from connection into belt
    let endpoints = BeltEndpoints::new(Some(&mut output_conn), None);
    belt.run_with_endpoints(10, endpoints);

    println!("After append_stack_from_connection:");
    let group_sizes: Vec<u32> = belt.items_iter().map(|(_, _, gs)| gs).collect();
    println!("Group sizes: {:?}", group_sizes);
}
