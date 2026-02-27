//! Tests for the research accumulation system.
//!
//! Research points are accumulated when factories complete production cycles.
//! Points accumulate in segment-local counters, merged by World after each tick.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{ItemType, ResearchTypeId};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const CYCLE_TICKS: u16 = 5;
const WATTS: u64 = 100;

const RESEARCH_RED: ResearchTypeId = ResearchTypeId(0);
const RESEARCH_BLUE: ResearchTypeId = ResearchTypeId(1);

// =========================================================================
// Basic Accumulation Tests
// =========================================================================

#[test]
fn source_factory_accumulates_research() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS).unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    // Run enough ticks for multiple cycle completions
    // Cycle takes 5 ticks + pipeline startup
    for _ in 0..30 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Should have accumulated research points, got {points}"
    );
    // At 5-tick cycles, after 30 ticks we expect roughly 5 completions (accounting for startup)
    assert!(
        points >= 30,
        "Expected at least 30 points (3+ cycles * 10 points), got {points}"
    );
}

#[test]
fn multiple_research_types_accumulate_independently() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS * 2).unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .factory(
            FactoryBuilder::source(ITEM_B, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_BLUE, 25),
        )
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..30 {
        world.run();
    }

    let red = world.research_points(RESEARCH_RED);
    let blue = world.research_points(RESEARCH_BLUE);
    assert!(red > 0, "Red research should accumulate");
    assert!(blue > 0, "Blue research should accumulate");
    // Blue contributes 2.5x more per cycle, both have same cycle time
    assert!(
        blue > red,
        "Blue ({blue}) should be greater than red ({red})"
    );
}

#[test]
fn drain_returns_points_and_resets() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS).unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..30 {
        world.run();
    }

    let drained = world.drain_research();
    assert!(
        !drained.is_empty(),
        "Drain should return accumulated points"
    );
    let red_drained = drained.get(&RESEARCH_RED).copied().unwrap_or(0);
    assert!(red_drained > 0);

    // After drain, accumulator should be empty
    assert_eq!(world.research_points(RESEARCH_RED), 0);
    assert!(world.research_accumulated().is_empty());

    // Run more ticks — accumulates fresh
    for _ in 0..30 {
        world.run();
    }
    assert!(world.research_points(RESEARCH_RED) > 0);
}

// =========================================================================
// Edge Cases
// =========================================================================

#[test]
fn factory_without_research_does_not_contribute() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS).unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS).with_power_consumer(power_node, WATTS),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..30 {
        world.run();
    }

    assert!(
        world.research_accumulated().is_empty(),
        "No research should accumulate without research_contribution"
    );
}

#[test]
fn no_power_means_no_research() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    // No generator — 0% satisfaction
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..30 {
        world.run();
    }

    assert_eq!(
        world.research_points(RESEARCH_RED),
        0,
        "No power = no cycle completions = no research"
    );
}

#[test]
fn sink_factory_with_research_accumulates() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS * 2).unwrap();

    // Source → Sink(research)
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS).with_power_consumer(power_node, WATTS),
        )
        .factory(
            FactoryBuilder::sink(vec![(ITEM_A, 1)], CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 5),
        )
        .connect_factories(0, 0, 1, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..60 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Sink factory with research should accumulate points, got {points}"
    );
}

// =========================================================================
// Multi-Segment Tests
// =========================================================================

#[test]
fn multi_segment_research_merges() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, WATTS * 2).unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 1: contributes RESEARCH_RED
    let seg1 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    // Segment 2: also contributes RESEARCH_RED
    let seg2 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_B, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(seg1).unwrap();
    world.add_segment(seg2).unwrap();

    for _ in 0..30 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    // Both segments contribute 10 points per cycle, so total should be roughly
    // double what a single segment produces
    assert!(
        points >= 60,
        "Two segments should contribute at least 60 points (3+ cycles * 10 * 2), got {points}"
    );
}
