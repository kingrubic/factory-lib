//! Shared test utilities for integration tests.
//!
//! This module provides common helpers used across integration test files.
//! Factory and belt helpers have been moved to `factory_core::utils`.

#![allow(dead_code)]
#![allow(unused_imports)]

mod belt_checker;
mod segments;

pub use belt_checker::*;
pub use segments::*;

use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, Storage};
use factory_core::world::{Segment, World};
use factory_types::{
    CompactPower, ItemType, Power, PowerNetworkId, PowerNodeId, SegmentId, SlotLimitConfigId,
};

// =============================================================================
// Slot Limit Helpers
// =============================================================================

/// Registers a `SlotLimitConfig` with the given limit in the World's registry
/// and returns the ID.
pub fn slot_cfg(world: &mut World, limit: u16) -> SlotLimitConfigId {
    world.add_slot_limit_config(SlotLimitConfig::new(limit))
}

/// Config ID for the test registry's u16::MAX slot limit.
///
/// Matches the ID at index 0 created by [`test_registry`].
/// Also compatible with `SegmentBuilder::build()` and `SegmentMutation::commit()`,
/// which internally create a registry with unlimited at index 0.
pub const TEST_CFG: SlotLimitConfigId = SlotLimitConfigId(0);

/// Creates a registry with a single u16::MAX slot limit config at [`TEST_CFG`].
pub fn test_registry() -> SlotLimitConfigRegistry {
    let mut registry = SlotLimitConfigRegistry::new();
    registry.add(SlotLimitConfig::new(u16::MAX));
    registry
}

// =============================================================================
// Test Item Constants
// =============================================================================

/// Standard test item type A.
pub const ITEM_A: ItemType = 1;
/// Standard test item type B.
pub const ITEM_B: ItemType = 2;
/// Standard test item type C.
pub const ITEM_C: ItemType = 3;
/// Standard test item type D.
pub const ITEM_D: ItemType = 4;

/// Default production cycle duration in ticks.
pub const DEFAULT_CYCLE_TICKS: u64 = 60;
/// Default power generation rate (J/tick).
pub const DEFAULT_GENERATOR_WATTS: Power = 10_000;

// =============================================================================
// Power Network Setup Helpers
// =============================================================================

/// Creates a World with a single power node and passive generator.
///
/// Returns the world, power node ID, and network ID for use in tests.
///
/// # Example
///
/// ```ignore
/// let (mut world, power_node, network) = setup_powered_world(1000);
/// // Build segment using power_node...
/// let segment_id = world.add_segment(segment).unwrap();
/// ```
pub fn setup_powered_world(power: Power) -> (World, PowerNodeId, PowerNetworkId) {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world
        .network_for_node(power_node)
        .expect("power node should have network");
    let _gen = world.add_passive_generator(power as CompactPower);
    world
        .attach_passive_generator(_gen, power_node)
        .expect("node should exist");
    (world, power_node, network)
}

/// Creates a World with a single power node and passive generator (sequential mode).
///
/// Same as [`setup_powered_world`] but uses `World::new_sequential()`.
pub fn setup_powered_world_sequential(power: Power) -> (World, PowerNodeId, PowerNetworkId) {
    let mut world = World::new_sequential();
    let power_node = world.add_power_node();
    let network = world
        .network_for_node(power_node)
        .expect("power node should have network");
    let _gen = world.add_passive_generator(power as CompactPower);
    world
        .attach_passive_generator(_gen, power_node)
        .expect("node should exist");
    (world, power_node, network)
}

/// Adds a power network to an existing world.
///
/// Returns the power node ID and network ID.
pub fn add_power_network(world: &mut World, power: Power) -> (PowerNodeId, PowerNetworkId) {
    let power_node = world.add_power_node();
    let network = world
        .network_for_node(power_node)
        .expect("power node should have network");
    let _gen = world.add_passive_generator(power as CompactPower);
    world
        .attach_passive_generator(_gen, power_node)
        .expect("node should exist");
    (power_node, network)
}

// =============================================================================
// Segment Access Helpers
// =============================================================================

/// Executes a closure with read access to a segment.
///
/// Handles the `.segment().unwrap().lock().unwrap()` chain for you.
///
/// # Example
///
/// ```ignore
/// let count = with_segment(&world, segment_id, |seg| {
///     seg.storages()[0].total_item_count()
/// });
/// ```
pub fn with_segment<R>(world: &World, id: SegmentId, f: impl FnOnce(&Segment) -> R) -> R {
    let seg = world.segment(id).expect("segment should exist");
    let guard = seg.lock().expect("segment should not be poisoned");
    f(&guard)
}

/// Executes a closure with mutable access to a segment.
///
/// Handles the `.segment().unwrap().lock().unwrap()` chain for you.
pub fn with_segment_mut<R>(world: &World, id: SegmentId, f: impl FnOnce(&mut Segment) -> R) -> R {
    let seg = world.segment(id).expect("segment should exist");
    let mut guard = seg.lock().expect("segment should not be poisoned");
    f(&mut guard)
}

// =============================================================================
// Segment Helpers
// =============================================================================

/// Creates an empty segment with no entities.
pub fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

// =============================================================================
// Item Counting Helpers
// =============================================================================

/// Counts items of a specific type in a storage.
pub fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}
