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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, (WATTS * 2) as u32)
        .unwrap();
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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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
    let red_drained = drained.get(RESEARCH_RED).copied().unwrap_or(0);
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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, (WATTS * 2) as u32)
        .unwrap();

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
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, (WATTS * 2) as u32)
        .unwrap();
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

// =========================================================================
// Research Cap Tests
// =========================================================================

#[test]
fn research_cap_blocks_production() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    let segment_id = world.add_segment(segment).unwrap();

    // Set cap at 20 points (2 completions)
    world.set_research_cap(RESEARCH_RED, 20);

    // Run enough ticks for many cycles
    for _ in 0..100 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    // Should be capped: accumulated slightly at or above 20 (within one tick overshoot)
    assert!(
        points <= 30,
        "Research should be capped near 20, got {points}"
    );
    assert!(
        points >= 20,
        "Should have reached the cap of 20, got {points}"
    );

    // Storage should have limited items (factory blocked after cap)
    let storage_ref =
        factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(0, 0));
    let items = world.storage_item_count(storage_ref).unwrap();
    // With cap at 20 (2 cycles of 10), factory should have produced ~2 cycles worth
    assert!(
        items <= 5,
        "Factory should stop producing after research cap, got {items} items"
    );
}

#[test]
fn research_cap_raise_resumes_production() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    // Set tight cap
    world.set_research_cap(RESEARCH_RED, 10);

    // Run until capped
    for _ in 0..50 {
        world.run();
    }

    let points_before = world.research_points(RESEARCH_RED);
    assert!(
        points_before >= 10,
        "Should have hit the cap, got {points_before}"
    );

    // Raise cap
    world.set_research_cap(RESEARCH_RED, 100);

    // Run more ticks — should resume
    for _ in 0..50 {
        world.run();
    }

    let points_after = world.research_points(RESEARCH_RED);
    assert!(
        points_after > points_before,
        "Factory should resume after cap raise: before={points_before}, after={points_after}"
    );
}

#[test]
fn drain_unblocks_capped_research() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    // Cap at 10
    world.set_research_cap(RESEARCH_RED, 10);

    // Run until capped
    for _ in 0..50 {
        world.run();
    }

    assert!(world.research_points(RESEARCH_RED) >= 10);

    // Drain — should unblock
    let drained = world.drain_research();
    assert!(drained.get(RESEARCH_RED).copied().unwrap_or(0) >= 10);
    assert_eq!(world.research_points(RESEARCH_RED), 0);

    // Run more — should resume production
    for _ in 0..50 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Factory should resume after drain, got {points}"
    );
}

#[test]
fn research_cap_zero_blocks_immediately() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    let segment_id = world.add_segment(segment).unwrap();

    // Cap at 0 — should block from the start
    world.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..50 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    assert_eq!(
        points, 0,
        "Cap of 0 should prevent any research accumulation"
    );

    let storage_ref =
        factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(0, 0));
    let items = world.storage_item_count(storage_ref).unwrap();
    assert_eq!(items, 0, "Factory should never produce with cap=0");
}

#[test]
fn uncapped_types_unaffected() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, (WATTS * 3) as u32)
        .unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        // Factory 0: research RED (will be capped)
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        // Factory 1: research BLUE (uncapped)
        .factory(
            FactoryBuilder::source(ITEM_B, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_BLUE, 10),
        )
        // Factory 2: no research (should be unaffected)
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS).with_power_consumer(power_node, WATTS),
        )
        .storage(1000, cfg)
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .connect_factory_to_storage(2, 2)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Cap only RED at 0
    world.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..50 {
        world.run();
    }

    // RED should be blocked
    assert_eq!(world.research_points(RESEARCH_RED), 0);

    // BLUE should accumulate normally
    let blue = world.research_points(RESEARCH_BLUE);
    assert!(
        blue > 0,
        "Uncapped BLUE research should accumulate, got {blue}"
    );

    // No-research factory should produce items normally
    let storage_ref =
        factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(2, 0));
    let items = world.storage_item_count(storage_ref).unwrap();
    assert!(
        items > 0,
        "Non-research factory should produce normally, got {items} items"
    );
}

#[test]
fn remove_cap_unblocks() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    // Set cap at 0
    world.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..30 {
        world.run();
    }

    assert_eq!(world.research_points(RESEARCH_RED), 0);

    // Remove cap entirely
    world.remove_research_cap(RESEARCH_RED);

    for _ in 0..30 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Factory should resume after cap removal, got {points}"
    );
}

#[test]
fn multi_segment_research_cap() {
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, (WATTS * 2) as u32)
        .unwrap();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two segments both produce RESEARCH_RED
    let seg1 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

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

    // Cap across segments
    world.set_research_cap(RESEARCH_RED, 20);

    for _ in 0..100 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    // Both segments contribute, cap should apply globally
    assert!(points >= 20, "Should reach cap of 20, got {points}");
    assert!(
        points <= 40,
        "Should be capped near 20 (with overshoot from two segments), got {points}"
    );
}

#[test]
fn research_slightly_overshoots_cap() {
    // Within a single tick, research can slightly exceed the cap.
    // The blocked set is computed BEFORE segment execution.
    let mut world = World::new();
    let power_node = world.add_power_node();
    let _network = world.network_for_node(power_node).unwrap();
    world
        .add_passive_generator(power_node, WATTS as u32)
        .unwrap();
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

    // Set cap at 15 (not a multiple of contribution=10)
    world.set_research_cap(RESEARCH_RED, 15);

    for _ in 0..100 {
        world.run();
    }

    let points = world.research_points(RESEARCH_RED);
    // The factory contributes 10 per cycle. After 1 cycle: 10 < 15 (ok).
    // After 2 cycles: 20 >= 15 (blocked). So overshoot is expected.
    assert!(points >= 15, "Should reach at least the cap, got {points}");
    assert!(
        points <= 30,
        "Overshoot should be bounded (at most one extra cycle), got {points}"
    );
}
