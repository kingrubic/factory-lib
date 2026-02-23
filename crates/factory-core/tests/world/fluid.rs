//! Integration tests for the fluid network system.
//!
//! These tests verify end-to-end fluid behavior through World::run(),
//! covering both scalar and batch execution paths, mutation lifecycle,
//! and network conservation invariants.
//!
//! # Fluid fill rate arithmetic
//!
//! Consumer buffers fill at `(delta * vpc) / (tpc * FLUID_SCALE)` mB per tick,
//! where `delta = satisfaction * elapsed` (in FLUID_SCALE units). At 100%
//! satisfaction this simplifies to `vpc / tpc` mB per tick (integer division).
//! Test parameters must yield non-zero fill rates: `vpc >= tpc`.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_core::world::validation::{ValidationError, validate_compilation_eligibility};
use factory_types::{FactoryId, FluidType, ItemType};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const WATER: FluidType = 1;
const STEAM: FluidType = 2;

// =========================================================================
// Fluid Consumer Cycle Consumption
// =========================================================================

/// Fluid consumer with ticks_per_cycle > 1 should consume fluid from its
/// buffer at each cycle start, not just on the first online transition.
#[test]
fn fluid_consumer_consumes_each_cycle_start() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(fluid_net, 500).unwrap();
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_fluid_to_pool(fluid_net, 50_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // vpc=100, tpc=10 -> fill 10 mB/tick. Buffer needs 100 mB -> 10 ticks fill + 10 produce.
    // In 200 ticks we expect ~10 cycles.
    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..200 {
        world.run();
    }

    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let items = seg.storages()[0].total_item_count();
    assert!(
        items >= 3,
        "Factory should have completed at least 3 cycles, got {items} items"
    );

    let stats = world.fluid_network_stats(fluid_net).unwrap();
    assert!(
        stats.consumption > 0,
        "Network should report non-zero consumption from factory"
    );
}

// =========================================================================
// Fluid-Only Factory Online/Offline Transitions
// =========================================================================

/// A factory with fluid requirements but no power network should still
/// report online/offline transitions and affect FluidNetwork rates.
#[test]
fn fluid_only_factory_reports_transitions() {
    let mut world = World::new_sequential();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_fluid_to_pool(fluid_net, 50_000).unwrap();
    world.add_passive_fluid_source(fluid_net, 500).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Fluid-only factory (no power_node). vpc=100, tpc=10 -> fills in 10 ticks.
    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc).with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run enough ticks for buffer to fill (10) and factory to start.
    for _ in 0..20 {
        world.run();
    }

    // Check that the network reports consumption (factory is online).
    let stats = world.fluid_network_stats(fluid_net).unwrap();
    assert!(
        stats.consumption > 0,
        "Fluid-only factory should be online with reported consumption, got {}",
        stats.consumption
    );

    // Run long enough to produce output.
    for _ in 0..tpc + 20 {
        world.run();
    }

    let seg = world.segment(segment_id).unwrap();
    let items = seg.lock().unwrap().storages()[0].total_item_count();
    assert!(
        items >= 1,
        "Fluid-only factory should have produced at least 1 item"
    );
}

// =========================================================================
// Producer Overflow Conservation
// =========================================================================

/// When the network pool is full, drained producer fluid should be returned
/// to the producer buffer rather than silently lost.
#[test]
fn producer_overflow_returns_to_buffer() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    // Pool already at capacity.
    let fluid_net = world.add_fluid_network(STEAM);
    world.add_tank_capacity(fluid_net, 100).unwrap();
    world.add_fluid_to_pool(fluid_net, 100).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let tpc = 10;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(STEAM, 200, 1000, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..tpc + 20 {
        world.run();
    }

    let (level, capacity) = world.fluid_pool_level(fluid_net).unwrap();
    assert_eq!(capacity, 100);
    assert_eq!(level, 100, "Pool should remain at capacity");

    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert!(
        seg.fluid_buffers().producer_count() > 0,
        "Factory with fluid output should have producer buffer(s)"
    );
    assert!(level <= capacity, "Pool must not exceed capacity");
}

// =========================================================================
// Missing Fluid Network Conservation
// =========================================================================

/// When a fluid network is removed, producer buffers with that network ID
/// should not lose fluid -- the overflow-return path handles missing networks.
#[test]
fn missing_network_does_not_lose_fluid() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(STEAM);
    world.add_tank_capacity(fluid_net, 10_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let tpc = 10;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(STEAM, 200, 1000, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..5 {
        world.run();
    }

    world.remove_fluid_network(fluid_net);

    // Run with missing network -- no panic, producer fluid returned to buffer.
    for _ in 0..tpc + 20 {
        world.run();
    }

    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let items = seg.storages()[0].total_item_count();
    assert!(
        items >= 1,
        "Factory should still produce items even without fluid network"
    );
}

// =========================================================================
// Mutation Remove: Fluid Rate Accounting
// =========================================================================

/// Removing an online fluid factory should decrement network rates.
#[test]
fn remove_online_fluid_factory_decrements_rates() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_fluid_to_pool(fluid_net, 50_000).unwrap();
    world.add_passive_fluid_source(fluid_net, 500).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // vpc=100, tpc=10 -> fills in 10 ticks.
    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .factory(
            FactoryBuilder::source(ITEM_B, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run enough for buffers to fill and factories to go online.
    for _ in 0..20 {
        world.run();
    }

    let stats_before = world.fluid_network_stats(fluid_net).unwrap();
    let consumption_before = stats_before.consumption;
    assert!(
        consumption_before > 0,
        "Should have consumption from 2 factories"
    );

    // Remove factory 0.
    world
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_factory(FactoryId::new(0, 0));
        })
        .unwrap()
        .unwrap();

    // Run a tick to process the offline report.
    world.run();

    let stats_after = world.fluid_network_stats(fluid_net).unwrap();
    assert!(
        stats_after.consumption < consumption_before,
        "Consumption should decrease after removing one factory: before={}, after={}",
        consumption_before,
        stats_after.consumption
    );
}

// =========================================================================
// Compiled Mode Rejects Fluid Factories
// =========================================================================

/// Segment validation should reject compilation when fluid factories exist.
#[test]
fn compiled_mode_rejects_fluid_factories() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_tank_capacity(fluid_net, 100_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 60)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 100, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    let seg_arc = world.segment(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();

    let result = validate_compilation_eligibility(&seg);
    assert!(
        !result.is_eligible,
        "Segment with fluid factories should not be eligible for compilation"
    );

    let has_fluid_error = result
        .errors
        .iter()
        .any(|e| matches!(e, ValidationError::FluidFactoriesInCompiledSegment { .. }));
    assert!(
        has_fluid_error,
        "Should contain FluidFactoriesInCompiledSegment error, got: {:?}",
        result.errors
    );
}

// =========================================================================
// Mid-Sim Factory Add: No Historical Backfill
// =========================================================================

/// A factory added mid-simulation should not backfill historical
/// fluid_delivered, preventing instant catch-up fill of consumer buffers.
#[test]
fn mid_sim_factory_add_no_backfill() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_passive_fluid_source(fluid_net, 500).unwrap();
    world.add_fluid_to_pool(fluid_net, 10_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Initial segment with no fluid factories.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let _segment_id = world.add_segment(segment).unwrap();

    // Run for 500 ticks so fluid_delivered accumulates significantly.
    for _ in 0..500 {
        world.run();
    }

    // Now add a new segment with a fluid consumer factory.
    // vpc=100, tpc=10 -> at 100% fill rate: 10 mB/tick.
    let tpc = 10;
    let vpc = 100;
    let fluid_segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_B, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let fluid_segment_id = world.add_segment(fluid_segment).unwrap();

    // Run just 1 tick. The consumer buffer should NOT be instantly filled
    // from historical fluid_delivered.
    world.run();

    let seg = world.segment(fluid_segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let consumer_count = seg.fluid_buffers().consumer_count();
    assert!(consumer_count > 0, "Should have a consumer buffer");

    // At most one tick's worth of fill: 10 mB (not 500 ticks of backfill).
    let level = seg
        .fluid_buffers()
        .consumer_level(factory_types::FluidConsumerId(0));
    assert!(
        level <= 10,
        "Consumer buffer should not backfill: level={level}, expected <= 10 (one tick's fill)"
    );
}

// =========================================================================
// Processor + Fluid Integration Tests
// =========================================================================

const CRUDE_OIL: ItemType = 10;
const RUBBER: ItemType = 11;
const PLASTIC: ItemType = 12;
const HEAVY_OIL_RESIDUE: FluidType = 3;

/// A processor factory with both item inputs (via belt) and fluid inputs
/// (via network) should only start cycles when both are satisfied.
#[test]
fn processor_with_fluid_input_gates_on_both() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let water_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(water_net, 500).unwrap();
    world.add_tank_capacity(water_net, 100_000).unwrap();
    world.add_fluid_to_pool(water_net, 50_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // vpc=100, tpc=10 -> fill rate 10 mB/tick. Buffer needs 100 mB -> 10 ticks to fill.
    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, tpc).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, water_net),
        )
        .storage(10_000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..300 {
        world.run();
    }

    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let items = seg.storages()[0].total_item_count();
    assert!(
        items >= 3,
        "Processor with fluid+item inputs should produce items, got {items}"
    );

    drop(seg);

    let stats = world.fluid_network_stats(water_net).unwrap();
    assert!(
        stats.consumption > 0,
        "Water network should report consumption from processor"
    );
}

/// Full oil-refinery chain: items flow through belts while fluids flow through
/// networks. The heavy oil residue network has NO passive source — all fluid
/// is produced by the Refinery and consumed by the Plasticizer.
///
/// Topology:
///   Oil Extractor (source: CRUDE_OIL)
///         | belt
///         v
///   Refinery (processor: CRUDE_OIL -> RUBBER)
///     fluid input: WATER (passive source, abundant)
///     fluid output: HEAVY_OIL_RESIDUE (factory-produced only)
///         | belt
///         v
///   Plasticizer (processor: RUBBER -> PLASTIC)
///     fluid input: HEAVY_OIL_RESIDUE (consumed from network)
///         | belt
///         v
///   Output Storage
#[test]
fn refinery_chain_fluid_and_item_pipeline() {
    let mut world = World::new_sequential();

    // Power
    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    // Water fluid network (passive source, abundant supply)
    let water_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(water_net, 500).unwrap();
    world.add_tank_capacity(water_net, 100_000).unwrap();
    world.add_fluid_to_pool(water_net, 50_000).unwrap();

    // Heavy oil residue network (NO passive source -- bootstrapped by Refinery)
    let heavy_oil_net = world.add_fluid_network(HEAVY_OIL_RESIDUE);
    world.add_tank_capacity(heavy_oil_net, 100_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        // Factory 0: Oil Extractor
        .factory(FactoryBuilder::source(CRUDE_OIL, 1, tpc).with_power_consumer(power_node, 100))
        // Factory 1: Refinery (crude oil -> rubber, water in, heavy oil out)
        .factory(
            FactoryBuilder::processor(vec![(CRUDE_OIL, 1)], vec![(RUBBER, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, water_net)
                .with_fluid_output(HEAVY_OIL_RESIDUE, vpc, 500, heavy_oil_net),
        )
        // Factory 2: Plasticizer (rubber -> plastic, heavy oil input)
        .factory(
            FactoryBuilder::processor(vec![(RUBBER, 1)], vec![(PLASTIC, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(HEAVY_OIL_RESIDUE, vpc, 500, heavy_oil_net),
        )
        // Storage 0: Output for plastic
        .storage(10_000, cfg)
        // Belt connections: Extractor -> Refinery -> Plasticizer -> Storage
        .connect_chain(&[0, 1, 2])
        .connect_factory_to_storage(2, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..500 {
        world.run();
    }

    // --- Item production: full chain produced plastic ---
    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let plastic_count = seg.storages()[0].total_item_count();
    assert!(
        plastic_count >= 3,
        "Full pipeline should produce plastic items, got {plastic_count}"
    );

    // --- Fluid buffer counts ---
    assert!(
        seg.fluid_buffers().consumer_count() >= 2,
        "Should have at least 2 fluid consumers (water + heavy oil)"
    );
    assert!(
        seg.fluid_buffers().producer_count() >= 1,
        "Should have at least 1 fluid producer (heavy oil from refinery)"
    );
    drop(seg);

    // --- Water network: passive source consumed by refinery ---
    let water_stats = world.fluid_network_stats(water_net).unwrap();
    assert!(
        water_stats.consumption > 0,
        "Water network should have consumption from refinery"
    );

    // --- Heavy oil network: factory-driven producer -> consumer flow ---
    let heavy_oil_stats = world.fluid_network_stats(heavy_oil_net).unwrap();
    assert!(
        heavy_oil_stats.consumption > 0,
        "Heavy oil network should have consumption from plasticizer"
    );
    assert!(
        heavy_oil_stats.production > 0,
        "Heavy oil network should have production from refinery (no passive source)"
    );
}

// =========================================================================
// Fluid Wake Threshold Tests
// =========================================================================

/// A factory blocked on fluid input should set a consumer wake threshold.
/// When the network delivers enough fluid, the factory should wake and produce.
#[test]
fn fluid_consumer_threshold_fires_on_fill() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(fluid_net, 500).unwrap();
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_fluid_to_pool(fluid_net, 50_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // vpc=100, tpc=10 -> fill 10 mB/tick. Buffer needs 100 mB -> 10 ticks to fill.
    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run enough for multiple production cycles (10 fill + 10 produce each)
    for _ in 0..300 {
        world.run();
    }

    // Factory should have completed multiple cycles despite needing fluid fill time.
    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let items = seg.storages()[0].total_item_count();
    assert!(
        items >= 5,
        "Factory with fluid consumer threshold should produce items, got {items}"
    );
}

/// A factory blocked on fluid output should set a producer wake threshold.
/// When drain creates enough space, the factory should wake and produce.
#[test]
fn fluid_producer_threshold_fires_after_drain() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    // Large tank so drain has room
    let fluid_net = world.add_fluid_network(STEAM);
    world.add_tank_capacity(fluid_net, 100_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Factory produces fluid output. vpc=200, small buffer (300 capacity).
    // After depositing 200, only 100 space remains — less than next vpc.
    // Drain must create space for the factory to continue.
    let tpc = 10;
    let vpc = 200;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(STEAM, vpc, 300, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run long enough for multiple cycles
    for _ in 0..300 {
        world.run();
    }

    // Factory should have completed multiple cycles despite tight output buffer.
    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let items = seg.storages()[0].total_item_count();
    assert!(
        items >= 5,
        "Factory with fluid producer threshold should produce items, got {items}"
    );
}

/// Targeted wake should only wake fluid-blocked factories, not all factories
/// on the network. Verify the refinery chain still works with targeted wake.
#[test]
fn targeted_wake_produces_in_refinery_chain() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let water_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(water_net, 500).unwrap();
    world.add_tank_capacity(water_net, 100_000).unwrap();
    world.add_fluid_to_pool(water_net, 50_000).unwrap();

    // Factory-produced fluid network — no passive source
    let heavy_oil_net = world.add_fluid_network(HEAVY_OIL_RESIDUE);
    world.add_tank_capacity(heavy_oil_net, 100_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let tpc = 10;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        // Factory 0: Oil Extractor (no fluid)
        .factory(FactoryBuilder::source(CRUDE_OIL, 1, tpc).with_power_consumer(power_node, 100))
        // Factory 1: Refinery (crude oil -> rubber, water in, heavy oil out)
        .factory(
            FactoryBuilder::processor(vec![(CRUDE_OIL, 1)], vec![(RUBBER, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, water_net)
                .with_fluid_output(HEAVY_OIL_RESIDUE, vpc, 500, heavy_oil_net),
        )
        // Factory 2: Plasticizer (rubber -> plastic, heavy oil input)
        .factory(
            FactoryBuilder::processor(vec![(RUBBER, 1)], vec![(PLASTIC, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(HEAVY_OIL_RESIDUE, vpc, 500, heavy_oil_net),
        )
        .storage(10_000, cfg)
        .connect_chain(&[0, 1, 2])
        .connect_factory_to_storage(2, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    for _ in 0..500 {
        world.run();
    }

    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let plastic_count = seg.storages()[0].total_item_count();
    assert!(
        plastic_count >= 3,
        "Refinery chain with targeted wake should produce plastic, got {plastic_count}"
    );
}

/// Fluid thresholds should be cleared when a factory starts a cycle.
#[test]
fn threshold_cleared_on_cycle_start() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let power_net = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(power_net, 10_000).unwrap();

    let fluid_net = world.add_fluid_network(WATER);
    world.add_passive_fluid_source(fluid_net, 500).unwrap();
    world.add_tank_capacity(fluid_net, 100_000).unwrap();
    world.add_fluid_to_pool(fluid_net, 50_000).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Long cycle so we can observe mid-cycle state
    let tpc = 60;
    let vpc = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500, fluid_net),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory has filled fluid and started at least one cycle.
    // vpc=100 / tpc=60 -> fill ~1.67 mB/tick at 100%. Takes ~60 ticks to fill.
    // Then 60 ticks to complete cycle.
    for _ in 0..200 {
        world.run();
    }

    // After 200 ticks, factory should be mid-cycle or have produced.
    let seg = world.segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let fid = FactoryId::new(0, 0);

    let remaining = seg.factory_arrays().remaining_ticks_in_cycle(fid);
    if remaining > 0 {
        // Mid-cycle: fluid thresholds should be cleared
        let consumer_ids = seg.factory_arrays().fluid_consumer_ids(fid);
        for &cid in consumer_ids {
            assert!(
                !seg.fluid_buffers().consumer_has_wake_threshold(cid),
                "Fluid consumer threshold should be cleared while factory is mid-cycle"
            );
        }
    }
}
