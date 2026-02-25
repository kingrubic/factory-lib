//! Integration tests for belt shrink operations + group_size preservation.
//!
//! These tests verify that shrinking a belt and then appending via a connection
//! endpoint doesn't corrupt group_size metadata (which would cause underflows).

use crate::logistics::belt_endpoints::{BeltEndpoints, SinkEndpoint};
use crate::logistics::buffer::BeltSource;
use crate::logistics::buffer::{BufferFilter, OutputItemBuffer};
use crate::logistics::config::{SlotLimitConfig, StackSizeConfig};
use crate::logistics::{Belt, MultiStack};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, SlotLimitConfigId};

const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

// =========================================================================
// Shrink from back + group_size
// =========================================================================

/// Shrinking from the back should leave group_size valid so that
/// subsequent append_stack_from_connection doesn't underflow.
#[test]
fn shrink_back_preserves_group_size_for_append() {
    let config = StackSizeConfig::default();

    // Build a group of 3 contiguous BeltItems at the front: [A B C _ _ _]
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 6) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 3) as BeltDistance,
        vec![
            (MultiStack::new(1, 1), Some(0)), // A, gap=0 to B
            (MultiStack::new(1, 1), Some(0)), // B, gap=0 to C
            (MultiStack::new(1, 1), None),    // C, last in group
        ],
    );

    // Shrink from back removes only empty space
    belt.shrink_from_back(ITEM_SIZE as u32 * 2);
    assert_eq!(belt.length(), (ITEM_SIZE * 4) as BeltDistance);
    assert_eq!(belt.empty_space_back(), ITEM_SIZE as BeltDistance);
    belt.sanity_check();

    // Now add an item via the connection path — this reads tail group_size
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}

/// Shrink from back that pops items from a group should update group_size
/// so subsequent appends don't underflow.
#[test]
fn shrink_back_through_group_preserves_group_size() {
    let config = StackSizeConfig::default();

    // Group of 4 BeltItems: [A B C D _ _]
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 6) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 2) as BeltDistance,
        vec![
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), None),
        ],
    );

    // Shrink removes 2 empty + 1 item from back
    let displaced = belt.shrink_from_back(ITEM_SIZE as u32 * 3);
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].multiplicity, 1);
    assert_eq!(belt.item_count(), 3);
    belt.sanity_check();

    // Append should not panic — reads tail group_size
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}

/// Shrink from back through a group where BeltItems have multiplicity > 1.
/// Verifies group_size is consistent for subsequent append.
#[test]
fn shrink_back_multistack_group_preserves_group_size() {
    let config = StackSizeConfig::default();

    // Group of 3 BeltItems, each with multiplicity 2: [AA BB CC]
    // Total occupied space: 3 * 2 * ITEM_SIZE = 6 * ITEM_SIZE
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 8) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 2) as BeltDistance,
        vec![
            (MultiStack::with_multiplicity(1, 1, 2), Some(0)),
            (MultiStack::with_multiplicity(1, 1, 2), Some(0)),
            (MultiStack::with_multiplicity(1, 1, 2), None),
        ],
    );

    // Shrink removes 2 empty + 2 items (one full BeltItem with mult=2)
    let displaced = belt.shrink_from_back(ITEM_SIZE as u32 * 4);
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].multiplicity, 2);
    assert_eq!(belt.item_count(), 4); // 2 BeltItems * 2 multiplicity each
    belt.sanity_check();

    // Append via connection — reads tail group_size, must not underflow
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}

/// Partial cut into a high-multiplicity BeltItem within a group, then append.
/// The survivor gets group_size=1 (new group), must not corrupt subsequent ops.
#[test]
fn shrink_back_partial_multistack_in_group_then_append() {
    let config = StackSizeConfig::default();

    // Group of 2 BeltItems: [A(m=1) B(m=3)] — 4 total stacks
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 6) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 2) as BeltDistance,
        vec![
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::with_multiplicity(2, 1, 3), None),
        ],
    );

    // Shrink removes 2 empty + half an item: cuts into B, removes 1 stack
    let displaced = belt.shrink_from_back(ITEM_SIZE as u32 * 2 + ITEM_SIZE as u32 / 2);
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].item_type, 2);
    assert_eq!(displaced[0].multiplicity, 1);
    // Surviving B has multiplicity 2, in its own group (group_size=1)
    assert_eq!(belt.item_count(), 3); // A(1) + B(2)
    belt.sanity_check();

    // Append should work — tail is the survivor with group_size=1
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}

// =========================================================================
// Shrink from front + group_size
// =========================================================================

/// Shrink from front that pops items should update group_size correctly.
#[test]
fn shrink_front_through_group_preserves_group_size() {
    let config = StackSizeConfig::default();

    // Group of 4 BeltItems at front: [A B C D _ _]
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 6) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 2) as BeltDistance,
        vec![
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), Some(0)),
            (MultiStack::new(1, 1), None),
        ],
    );

    // Shrink removes 1 item from front
    let displaced = belt.shrink_from_front(ITEM_SIZE as u32);
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].multiplicity, 1);
    assert_eq!(belt.item_count(), 3);
    belt.sanity_check();

    // Append via connection should work
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}

/// Shrink from front through a group where BeltItems have multiplicity > 1.
#[test]
fn shrink_front_multistack_group_preserves_group_size() {
    let config = StackSizeConfig::default();

    // Group of 3 BeltItems, each with multiplicity 2: [AA BB CC _ _]
    let mut belt = Belt::with_state(
        (ITEM_SIZE * 8) as BeltDistance,
        ITEM_SIZE as BeltSpeed,
        0,
        (ITEM_SIZE * 2) as BeltDistance,
        vec![
            (MultiStack::with_multiplicity(1, 1, 2), Some(0)),
            (MultiStack::with_multiplicity(1, 1, 2), Some(0)),
            (MultiStack::with_multiplicity(1, 1, 2), None),
        ],
    );

    // Shrink removes front BeltItem (2 stacks)
    let displaced = belt.shrink_from_front(ITEM_SIZE as u32 * 2);
    assert_eq!(displaced.len(), 1);
    assert_eq!(displaced[0].multiplicity, 2);
    assert_eq!(belt.item_count(), 4);
    belt.sanity_check();

    // Append via connection
    let mut input = OutputItemBuffer::new(
        TEST_CONFIG_ID,
        &SlotLimitConfig::new(10),
        1,
        BufferFilter::Typed(99),
    );
    assert!(input.accept_multistack(&MultiStack::new(99, 1)));
    belt.run_with_endpoints(
        1,
        BeltEndpoints::new(
            Some(&mut input as &mut dyn BeltSource),
            SinkEndpoint::Disconnected,
            &config,
        ),
    );
    belt.sanity_check();
}
