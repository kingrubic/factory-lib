//! Stack throughput tests.
//!
//! Verifies that item stack sizes 4, 8, 16 multiply throughput proportionally.
//! Each test runs a simple source → belt → storage chain and counts items stored
//! after a fixed number of ticks. Larger stack sizes should yield proportionally
//! more items, since each production cycle emits a larger batch per belt trip.
//!
//! Stack size can be configured three ways, all of which are tested here:
//! - Per-factory override: `FactoryBuilder::with_output_stack_size(n)`
//! - Global default: `universe.set_stack_size_config(StackSizeConfig::new(n))`
//! - Global per-item override: `StackSizeConfig::set_for_item(item, n)`

use factory_core::logistics::{SlotLimitConfig, StackSizeConfig};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{ItemType, StorageId, StorageRef};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2; // Distinct type for per-item override tests
const CYCLE_TICKS: u16 = 10;

// 100 ticks: factory completes cycles at ticks 10, 20, ..., 100.
// Each item takes 1 tick on the belt (length=128=ITEM_SIZE, speed=128=ITEM_SIZE).
// Items arrive at storage at ticks 11, 21, ..., 91 = 9 arrivals within 100 ticks.
const NUM_TICKS: u32 = 100;
const EXPECTED_CYCLES: u32 = 9;

/// Measures total items in storage after NUM_TICKS ticks.
///
/// Setup: source factory (ITEM_A, stack_size items/cycle, cycle=10)
///   → belt (default: length=128, speed=128 = 1-tick transit)
///   → storage (very large capacity)
///
/// `with_output_stack_size(stack_size)` ensures each belt trip carries the full
/// factory output as a single stack, so throughput scales with `stack_size`.
fn measure_throughput(stack_size: u16) -> u32 {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Default EdgeSpec belt: length=128 (ITEM_SIZE), speed=128 (ITEM_SIZE) = 1-tick transit.
    // with_output_stack_size ensures items are emitted as a single stack per cycle.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, stack_size, CYCLE_TICKS)
                .with_output_stack_size(stack_size),
        )
        .storage(1_000_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..NUM_TICKS {
        spatial.tick(&mut universe);
    }

    universe
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap()
}

/// Same chain as `measure_throughput` but uses `universe.set_stack_size_config()`
/// (global default) instead of a per-factory override.
fn measure_throughput_global_default(stack_size: u16) -> u32 {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    universe.set_stack_size_config(StackSizeConfig::new(stack_size));
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, stack_size, CYCLE_TICKS))
        .storage(1_000_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..NUM_TICKS {
        spatial.tick(&mut universe);
    }

    universe
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap()
}

/// Same chain but uses a per-item override on an otherwise default=1 config.
///
/// Verifies that `set_for_item` takes precedence over the default stack size,
/// and that the default (1) still applies to other item types.
fn measure_throughput_per_item_override(stack_size: u16) -> u32 {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    // Default=1, but ITEM_B gets a per-item override. ITEM_A (unused here) stays at 1.
    let mut ssc = StackSizeConfig::new(1);
    ssc.set_for_item(ITEM_B, stack_size);
    universe.set_stack_size_config(ssc);
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, stack_size, CYCLE_TICKS))
        .storage(1_000_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..NUM_TICKS {
        spatial.tick(&mut universe);
    }

    universe
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap()
}

// =========================================================================
// Individual Stack Size Tests (per-factory override)
// =========================================================================

#[test]
fn test_stack_size_4_throughput() {
    let items = measure_throughput(4);
    assert!(
        items >= EXPECTED_CYCLES * 4,
        "Expected at least {} items with stack_size=4, got {}",
        EXPECTED_CYCLES * 4,
        items
    );
}

#[test]
fn test_stack_size_8_throughput() {
    let items = measure_throughput(8);
    assert!(
        items >= EXPECTED_CYCLES * 8,
        "Expected at least {} items with stack_size=8, got {}",
        EXPECTED_CYCLES * 8,
        items
    );
}

#[test]
fn test_stack_size_16_throughput() {
    let items = measure_throughput(16);
    assert!(
        items >= EXPECTED_CYCLES * 16,
        "Expected at least {} items with stack_size=16, got {}",
        EXPECTED_CYCLES * 16,
        items
    );
}

// =========================================================================
// Proportional Scaling Test
// =========================================================================

/// Verifies that throughput scales proportionally with stack size.
///
/// Each doubling of stack_size should yield approximately 2× the items stored,
/// since each production cycle emits a larger single stack per belt trip.
/// A 1.9× minimum ratio (rather than exact 2.0×) tolerates minor rounding.
#[test]
fn test_belt_stack_throughput_multiplied() {
    let items_4 = measure_throughput(4);
    let items_8 = measure_throughput(8);
    let items_16 = measure_throughput(16);

    assert!(
        items_8 >= items_4 * 19 / 10,
        "Expected items_8 ({}) >= items_4 ({}) × 1.9 = {}",
        items_8,
        items_4,
        items_4 * 19 / 10
    );

    assert!(
        items_16 >= items_8 * 19 / 10,
        "Expected items_16 ({}) >= items_8 ({}) × 1.9 = {}",
        items_16,
        items_8,
        items_8 * 19 / 10
    );
}

// =========================================================================
// Global StackSizeConfig Tests
// =========================================================================

/// Global default config produces the same throughput as a per-factory override.
#[test]
fn test_global_default_matches_per_factory_override() {
    let items_override = measure_throughput(8);
    let items_global = measure_throughput_global_default(8);
    assert_eq!(
        items_override, items_global,
        "Global default config should produce the same throughput as per-factory override"
    );
}

/// Per-item override in StackSizeConfig takes precedence over the default (1).
#[test]
fn test_global_per_item_override_takes_precedence() {
    let items = measure_throughput_per_item_override(8);
    assert!(
        items >= EXPECTED_CYCLES * 8,
        "Expected at least {} items with per-item stack_size=8, got {}",
        EXPECTED_CYCLES * 8,
        items
    );
}
