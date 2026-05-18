//! Tests for the research accumulation system.
//!
//! Research points are accumulated when factories complete production cycles.
//! Points accumulate in segment-local counters, merged by Universe after each tick.

use factory_core::logistics::SlotLimitConfig;
use factory_core::production::Recipe;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_spatial::SpatialSim;
use factory_types::{ItemBatch, ItemType, ResearchContribution, ResearchTypeId};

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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run enough ticks for multiple cycle completions
    // Cycle takes 5 ticks + pipeline startup
    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator((WATTS * 2) as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let red = universe.research_points(RESEARCH_RED);
    let blue = universe.research_points(RESEARCH_BLUE);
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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let drained = universe.drain_research();
    assert!(
        !drained.is_empty(),
        "Drain should return accumulated points"
    );
    let red_drained = drained.get(RESEARCH_RED).copied().unwrap_or(0);
    assert!(red_drained > 0);

    // After drain, accumulator should be empty
    assert_eq!(universe.research_points(RESEARCH_RED), 0);
    assert!(universe.research_accumulated().is_empty());

    // Run more ticks — accumulates fresh
    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }
    assert!(universe.research_points(RESEARCH_RED) > 0);
}

// =========================================================================
// Edge Cases
// =========================================================================

#[test]
fn factory_without_research_does_not_contribute() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS).with_power_consumer(power_node, WATTS),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    assert!(
        universe.research_accumulated().is_empty(),
        "No research should accumulate without research_contribution"
    );
}

#[test]
fn no_power_means_no_research() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    // No generator — 0% satisfaction
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    assert_eq!(
        universe.research_points(RESEARCH_RED),
        0,
        "No power = no cycle completions = no research"
    );
}

#[test]
fn sink_factory_with_research_accumulates() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator((WATTS * 2) as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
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
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..60 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator((WATTS * 2) as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 1: contributes RESEARCH_RED
    let seg1 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    // Segment 2: also contributes RESEARCH_RED
    let seg2 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_B, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, seg1).unwrap();
    spatial.add_segment(&mut universe, world, seg2).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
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

/// Phase 2E — single-player tests run universe.run() directly with no
/// server pipeline. The inline `compute_research_blocked` in
/// `run_phase2` is gone, so standalone callers must drive the bitmap
/// update themselves (mirroring the per-tick auto-recompute the inline
/// block used to perform). This helper syncs the bitmap then ticks
/// once.
fn tick_once_standalone(universe: &mut Universe, spatial: &mut SpatialSim) {
    universe.sync_research_blocked_bitmap();
    spatial.tick(universe);
}

#[test]
fn research_cap_blocks_production() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Set cap at 20 points (2 completions)
    universe.set_research_cap(RESEARCH_RED, 20);

    // Run enough ticks for many cycles
    for _ in 0..100 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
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
    let storage_ref = factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(0));
    let items = universe.storage_item_count(storage_ref).unwrap();
    // With cap at 20 (2 cycles of 10), factory should have produced ~2 cycles worth
    assert!(
        items <= 5,
        "Factory should stop producing after research cap, got {items} items"
    );
}

#[test]
fn research_cap_raise_resumes_production() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Set tight cap
    universe.set_research_cap(RESEARCH_RED, 10);

    // Run until capped
    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points_before = universe.research_points(RESEARCH_RED);
    assert!(
        points_before >= 10,
        "Should have hit the cap, got {points_before}"
    );

    // Raise cap. Phase 2D Approach A: the raise no longer auto-wakes
    // the previously-capped factories; standalone callers must wake
    // explicitly. (Production server pipeline gets the wake via the
    // Phase-2E UpdateResearchBlocked op.)
    universe.set_research_cap(RESEARCH_RED, 100);
    universe.wake_research_factories(RESEARCH_RED);

    // Run more ticks — should resume
    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points_after = universe.research_points(RESEARCH_RED);
    assert!(
        points_after > points_before,
        "Factory should resume after cap raise: before={points_before}, after={points_after}"
    );
}

#[test]
fn drain_unblocks_capped_research() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Cap at 10
    universe.set_research_cap(RESEARCH_RED, 10);

    // Run until capped
    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    assert!(universe.research_points(RESEARCH_RED) >= 10);

    // Drain — should unblock the cap, but per Phase 2D Approach A the
    // drain no longer auto-wakes the factory. Standalone callers must
    // wake explicitly. (In production, the server's universe-mutation
    // lifecycle handles this via the Phase-2E UpdateResearchBlocked
    // op fired on the next tick.)
    let drained = universe.drain_research();
    assert!(drained.get(RESEARCH_RED).copied().unwrap_or(0) >= 10);
    assert_eq!(universe.research_points(RESEARCH_RED), 0);
    universe.wake_research_factories(RESEARCH_RED);

    // Run more — should resume production
    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Factory should resume after drain, got {points}"
    );
}

#[test]
fn research_cap_zero_blocks_immediately() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Cap at 0 — should block from the start
    universe.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
    assert_eq!(
        points, 0,
        "Cap of 0 should prevent any research accumulation"
    );

    let storage_ref = factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(0));
    let items = universe.storage_item_count(storage_ref).unwrap();
    assert_eq!(items, 0, "Factory should never produce with cap=0");
}

#[test]
fn uncapped_types_unaffected() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator((WATTS * 3) as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Cap only RED at 0
    universe.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..50 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    // RED should be blocked
    assert_eq!(universe.research_points(RESEARCH_RED), 0);

    // BLUE should accumulate normally
    let blue = universe.research_points(RESEARCH_BLUE);
    assert!(
        blue > 0,
        "Uncapped BLUE research should accumulate, got {blue}"
    );

    // No-research factory should produce items normally
    let storage_ref = factory_types::StorageRef::new(segment_id, factory_types::StorageId::new(2));
    let items = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        items > 0,
        "Non-research factory should produce normally, got {items} items"
    );
}

#[test]
fn remove_cap_unblocks() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Set cap at 0
    universe.set_research_cap(RESEARCH_RED, 0);

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    assert_eq!(universe.research_points(RESEARCH_RED), 0);

    // Remove cap entirely. Phase 2D Approach A: cap removal no longer
    // auto-wakes; the standalone caller wakes explicitly (production
    // server pipeline gets the wake via the Phase-2E
    // UpdateResearchBlocked op).
    universe.remove_research_cap(RESEARCH_RED);
    universe.wake_research_factories(RESEARCH_RED);

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Factory should resume after cap removal, got {points}"
    );
}

#[test]
fn multi_segment_research_cap() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator((WATTS * 2) as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two segments both produce RESEARCH_RED
    let seg1 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg2 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_B, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, seg1).unwrap();
    spatial.add_segment(&mut universe, world, seg2).unwrap();

    // Cap across segments
    universe.set_research_cap(RESEARCH_RED, 20);

    for _ in 0..100 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Set cap at 15 (not a multiple of contribution=10)
    universe.set_research_cap(RESEARCH_RED, 15);

    for _ in 0..100 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
    // The factory contributes 10 per cycle. After 1 cycle: 10 < 15 (ok).
    // After 2 cycles: 20 >= 15 (blocked). So overshoot is expected.
    assert!(points >= 15, "Should reach at least the cap, got {points}");
    assert!(
        points <= 30,
        "Overshoot should be bounded (at most one extra cycle), got {points}"
    );
}

// =========================================================================
// Mutation API Tests — verifying research works when set via set_factory_recipe
// =========================================================================

/// Helper: create a Universe with power, add a no-recipe factory via mutation API,
/// return (universe, segment_id, factory_id).
fn setup_no_recipe_factory() -> (
    Universe,
    SpatialSim,
    factory_types::SegmentId,
    factory_types::FactoryId,
) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create segment with a storage (output sink) and a no-recipe factory
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS).with_power_consumer(power_node, WATTS),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Get the factory ID (first factory in the segment)
    let factory_id = {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        seg.factory_arrays()
            .alive_factories()
            .next()
            .expect("should have a factory")
    };

    (universe, spatial, segment_id, factory_id)
}

#[test]
fn set_recipe_with_research_generates_points() {
    let (mut universe, mut spatial, segment_id, factory_id) = setup_no_recipe_factory();

    // Set a recipe WITH research via mutation API
    let recipe = Recipe::new(
        vec![],
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
    )
    .with_research(vec![ResearchContribution {
        research_type: RESEARCH_RED,
        amount: 10,
    }]);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe(factory_id, recipe, CYCLE_TICKS);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run enough ticks for cycles to complete
    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points = universe.research_points(RESEARCH_RED);
    assert!(
        points > 0,
        "Research should accumulate when set via mutation API, got {points}"
    );
}

#[test]
fn change_recipe_changes_research_type() {
    let (mut universe, mut spatial, segment_id, factory_id) = setup_no_recipe_factory();

    // Set recipe with RESEARCH_RED
    let recipe_red = Recipe::new(
        vec![],
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
    )
    .with_research(vec![ResearchContribution {
        research_type: RESEARCH_RED,
        amount: 10,
    }]);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe(factory_id, recipe_red, CYCLE_TICKS);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let red_before = universe.research_points(RESEARCH_RED);
    assert!(red_before > 0, "Red should accumulate first");

    // Drain to reset
    universe.drain_research();

    // Change recipe to RESEARCH_BLUE
    let recipe_blue = Recipe::new(
        vec![],
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
    )
    .with_research(vec![ResearchContribution {
        research_type: RESEARCH_BLUE,
        amount: 25,
    }]);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe(factory_id, recipe_blue, CYCLE_TICKS);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let red_after = universe.research_points(RESEARCH_RED);
    let blue_after = universe.research_points(RESEARCH_BLUE);
    assert_eq!(
        red_after, 0,
        "Red should stop accumulating after recipe change"
    );
    assert!(
        blue_after > 0,
        "Blue should accumulate after recipe change, got {blue_after}"
    );
}

#[test]
fn clear_recipe_stops_research() {
    let (mut universe, mut spatial, segment_id, factory_id) = setup_no_recipe_factory();

    // Set recipe with research
    let recipe = Recipe::new(
        vec![],
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
    )
    .with_research(vec![ResearchContribution {
        research_type: RESEARCH_RED,
        amount: 10,
    }]);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe(factory_id, recipe, CYCLE_TICKS);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points_before = universe.research_points(RESEARCH_RED);
    assert!(points_before > 0, "Should accumulate before clear");

    // Drain and clear recipe
    universe.drain_research();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.clear_factory_recipe(factory_id);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let points_after = universe.research_points(RESEARCH_RED);
    assert_eq!(
        points_after, 0,
        "No research should accumulate after clearing recipe"
    );
}

#[test]
fn multiple_research_contributions_per_recipe() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Use builder with chained with_research calls for multiple types
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10)
                .with_research(RESEARCH_BLUE, 25),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..30 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let red = universe.research_points(RESEARCH_RED);
    let blue = universe.research_points(RESEARCH_BLUE);
    assert!(red > 0, "Red should accumulate, got {red}");
    assert!(blue > 0, "Blue should accumulate, got {blue}");
    assert!(
        blue > red,
        "Blue (25/cycle) should be greater than red (10/cycle), got blue={blue}, red={red}"
    );
}

#[test]
fn research_blocked_any_type_blocks_factory() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(WATTS as u32);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Factory produces both red and blue research
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, WATTS)
                .with_research(RESEARCH_RED, 10)
                .with_research(RESEARCH_BLUE, 10),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Cap only RED at a very low value
    universe.set_research_cap(RESEARCH_RED, 10);
    // Blue is uncapped

    for _ in 0..100 {
        tick_once_standalone(&mut universe, &mut spatial);
    }

    let red = universe.research_points(RESEARCH_RED);
    let blue = universe.research_points(RESEARCH_BLUE);

    // Red should be capped (at most one overshoot cycle)
    assert!(
        red <= 20,
        "Red should be capped near 10 (with possible overshoot), got {red}"
    );
    // Blue should also be limited because the factory blocks when ANY type is capped
    assert!(
        blue <= 20,
        "Blue should also be limited since factory blocks when red is capped, got {blue}"
    );
}
