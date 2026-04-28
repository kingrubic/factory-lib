//! Tests for segment execution determinism.
//!
//! These tests verify that segments execute deterministically - running two
//! identical segments tick-by-tick produces identical results.
//!
//! Note: Comparison helpers are available in `tests/common/assertions.rs` if needed.

use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_types::{ItemType, PowerNodeRef, SegmentId, SlotLimitConfigId};

// Item type constants
const FUEL: ItemType = 100;
const RAW_MATERIAL: ItemType = 1;
const INTERMEDIATE: ItemType = 2;
const PRODUCT: ItemType = 3;

// Power constants
const GENERATOR_POWER_OUTPUT: u64 = 1000;
const FACTORY_ENERGY_PER_TICK: u64 = 50;

// Timing
const GENERATOR_CYCLE_TICKS: u16 = 10;
const FUEL_FACTORY_CYCLE_TICKS: u16 = 8;
const PROCESSOR_CYCLE_TICKS: u16 = 5;

/// Helper to build a complex segment with fuel generators, factories, and routers.
fn build_complex_segment(
    segment_id: SegmentId,
    power_node_id: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(segment_id)
        // Storage 0: Fuel source (enough fuel for the entire test)
        .storage_with_items(cfg, FUEL, 200)
        // Storage 1: Raw material source
        .storage_with_items(cfg, RAW_MATERIAL, 100)
        // Factory 0: Fuel generator - consumes fuel, produces power
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: Fuel producer - produces fuel from raw materials
        .factory(
            FactoryBuilder::processor(
                vec![(RAW_MATERIAL, 2)],
                vec![(FUEL, 1)],
                FUEL_FACTORY_CYCLE_TICKS,
            )
            .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        // Factory 2: Intermediate processor - processes raw materials
        .factory(
            FactoryBuilder::processor(
                vec![(RAW_MATERIAL, 1)],
                vec![(INTERMEDIATE, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK)
            .with_output_connections(2), // Two output connections for router
        )
        // Factory 3: Product maker A - consumes intermediate
        .factory(
            FactoryBuilder::processor(
                vec![(INTERMEDIATE, 1)],
                vec![(PRODUCT, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        // Factory 4: Product maker B - consumes intermediate
        .factory(
            FactoryBuilder::processor(
                vec![(INTERMEDIATE, 1)],
                vec![(PRODUCT, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        // Storage 2: Fuel collection from fuel producer
        .storage(1000, cfg)
        // Storage 3: Product collection A
        .storage(1000, cfg)
        // Storage 4: Product collection B
        .storage(1000, cfg)
        // Connections:
        // Storage 0 (fuel) -> Fuel Generator
        .connect_storage_to_factory(0, 0, 0)
        // Storage 1 (raw) -> Fuel Producer (input 0)
        .connect_storage_to_factory(1, 1, 0)
        // Storage 1 (raw) -> Intermediate Processor (input 0)
        .connect_storage_to_factory(1, 2, 0)
        // Fuel Producer -> Storage 2 (fuel collection)
        .connect_factory_to_storage(1, 2)
        // Intermediate Processor output 0 -> Product Maker A
        .connect_factories(2, 0, 3, 0)
        // Intermediate Processor output 1 -> Product Maker B
        .connect_factories(2, 1, 4, 0)
        // Product Maker A -> Storage 3
        .connect_factory_to_storage(3, 3)
        // Product Maker B -> Storage 4
        .connect_factory_to_storage(4, 4)
        .build_for_world(universe, universe.sole_world().unwrap())
}

// =========================================================================
// Determinism Tests
// =========================================================================

/// Tests that two identical segments produce identical results when run tick-by-tick.
#[test]
fn segment_determinism_with_power_and_routers() {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    // Create a universe with a power node
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    // The segment has multiple consumers each needing FACTORY_ENERGY_PER_TICK (50) power.
    // We add a passive generator providing GENERATOR_POWER_OUTPUT (1000) power.
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(GENERATOR_POWER_OUTPUT as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("should add passive generator");

    // Build two identical segments
    let mut segment_a = build_complex_segment(SegmentId::new(0, 0), power_node_id, cfg, &universe);
    let mut segment_b = build_complex_segment(SegmentId::new(1, 0), power_node_id, cfg, &universe);

    // Verify initial state is identical
    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run both segments for many ticks
    let tick_count = 200;
    for tick in 0..tick_count {
        // Update power satisfaction (simulate what Universe does)
        segment_a.set_network_satisfactions(&[1024]); // 100% satisfaction (1024 = POWER_SCALE)
        segment_b.set_network_satisfactions(&[1024]);

        // Update the power network to track power delivery over time
        universe
            .world_mut(network_id.world)
            .unwrap()
            .power_network_mut(network_id)
            .expect("network should exist")
            .update(tick, &[]);

        // Get power network reference
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();

        // Run both segments
        segment_a.prepare_sync_bitmaps();
        segment_a.run(&[network_ref], &config, &registry);
        segment_b.prepare_sync_bitmaps();
        segment_b.run(&[network_ref], &config, &registry);

        // Compare state every 10 ticks to avoid excessive overhead
        if tick % 10 == 0 || tick == tick_count - 1 {
            assert!(
                segment_a == segment_b,
                "Segment states diverged at tick {}",
                tick
            );
        }
    }

    // Final verification
    assert!(segment_a == segment_b, "Final segment states differ");

    // Verify that some production actually happened
    let product_count_a = segment_a.storages()[3].total_item_count();
    let product_count_b = segment_b.storages()[3].total_item_count();
    assert!(
        product_count_a > 0,
        "Expected production to happen, but storage 3 is empty"
    );
    assert_eq!(product_count_a, product_count_b);
}

/// Tests determinism with a simpler fuel-powered factory setup.
#[test]
fn segment_determinism_simple_fuel_bootstrap() {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    // The consumer needs FACTORY_ENERGY_PER_TICK (50) power per tick.
    // We add a passive generator providing 1000 power (more than enough).
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(GENERATOR_POWER_OUTPUT as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("should add passive generator");
    let build_segment = |segment_id: SegmentId| {
        SegmentBuilder::new()
            .with_id(segment_id)
            .storage_with_items(cfg, FUEL, 100)
            .factory(
                FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                    .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
            )
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
            )
            .storage(1000, cfg)
            .connect_storage_to_factory(0, 0, 0)
            .connect_factory_to_storage(1, 1)
            .build_for_world(&universe, universe.sole_world().unwrap())
    };

    let mut segment_a = build_segment(SegmentId::new(0, 0));
    let mut segment_b = build_segment(SegmentId::new(1, 0));

    // Verify initial state
    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 100 ticks
    for tick in 0..100 {
        segment_a.set_network_satisfactions(&[1024]);
        segment_b.set_network_satisfactions(&[1024]);

        // Update the power network to track power delivery over time
        universe
            .world_mut(network_id.world)
            .unwrap()
            .power_network_mut(network_id)
            .expect("network should exist")
            .update(tick, &[]);

        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment_a.prepare_sync_bitmaps();
        segment_a.run(&[network_ref], &config, &registry);
        segment_b.prepare_sync_bitmaps();
        segment_b.run(&[network_ref], &config, &registry);
    }

    // Final comparison
    assert!(segment_a == segment_b, "Final segment states differ");

    // Verify production happened
    let output_a = segment_a.storages()[1].total_item_count();
    assert!(
        output_a > 0,
        "Expected production to happen in simple setup"
    );
}

/// Tests determinism with router-based distribution.
#[test]
fn segment_determinism_router_distribution() {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(GENERATOR_POWER_OUTPUT as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("should add passive generator");
    let build_segment = |segment_id: SegmentId| {
        SegmentBuilder::new()
            .with_id(segment_id)
            // Source storage with raw materials
            .storage_with_items(cfg, RAW_MATERIAL, 100)
            // Producer factory with 2 outputs
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK)
                    .with_output_connections(2),
            )
            // Consumer A
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
            )
            // Consumer B
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
            )
            // Connect producer outputs to consumers via router
            .connect_factories(0, 0, 1, 0)
            .connect_factories(0, 1, 2, 0)
            .build_for_world(&universe, universe.sole_world().unwrap())
    };

    let mut segment_a = build_segment(SegmentId::new(0, 0));
    let mut segment_b = build_segment(SegmentId::new(1, 0));

    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 150 ticks
    for tick in 0..150 {
        segment_a.set_network_satisfactions(&[1024]);
        segment_b.set_network_satisfactions(&[1024]);

        // Update the power network to track power delivery over time
        universe
            .world_mut(network_id.world)
            .unwrap()
            .power_network_mut(network_id)
            .expect("network should exist")
            .update(tick, &[]);

        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment_a.prepare_sync_bitmaps();
        segment_a.run(&[network_ref], &config, &registry);
        segment_b.prepare_sync_bitmaps();
        segment_b.run(&[network_ref], &config, &registry);

        if tick % 10 == 0 {
            assert!(
                segment_a == segment_b,
                "Segment states diverged at tick {}",
                tick
            );
        }
    }

    assert!(segment_a == segment_b, "Final segment states differ");
}

// =========================================================================
// Universe-level state_hash Determinism Tests (gh #67)
// =========================================================================

/// Builds a `Universe` populated with a complex segment driven by the shared
/// power network, suitable for `state_hash` determinism comparisons.
fn build_world_for_hash_test(thread_count: usize) -> Universe {
    let mut universe = Universe::new_with_threads(thread_count);
    universe.add_world(factory_types::WorldCoords::default());
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();

    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let generator = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(GENERATOR_POWER_OUTPUT as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(generator, power_node_id)
        .expect("should add passive generator");

    let seg = build_complex_segment(SegmentId::new(0, 0), power_node_id, cfg, &universe);
    universe
        .add_segment(universe.sole_world().unwrap(), seg)
        .expect("should add segment");

    universe
}

fn run_state_hash_determinism(thread_count: usize) {
    let mut world_a = build_world_for_hash_test(thread_count);
    let mut world_b = build_world_for_hash_test(thread_count);

    // Initial hashes must match before any ticks run.
    assert_eq!(
        world_a.state_hash(),
        world_b.state_hash(),
        "initial state_hash differs (threads={thread_count})"
    );

    let tick_count = 500;
    for tick in 0..tick_count {
        world_a.run();
        world_b.run();

        let hash_a = world_a.state_hash();
        let hash_b = world_b.state_hash();
        assert_eq!(
            hash_a, hash_b,
            "state_hash diverged at tick {tick} (threads={thread_count}): \
             {hash_a:016x} vs {hash_b:016x}"
        );
    }
}

/// State-hash determinism (gh #67): two `Universe`s constructed
/// identically and ticked in lockstep must produce the same
/// `state_hash()` every tick.
#[test]
fn world_state_hash_determinism_sequential() {
    run_state_hash_determinism(1);
}

/// Parallel variant: verifies that the parallel segment/network phases do
/// not introduce nondeterministic state ordering that would be visible in
/// the canonical `UniverseSnapshot` (and therefore in `state_hash`).
#[test]
fn world_state_hash_determinism_parallel() {
    run_state_hash_determinism(4);
}

/// Sanity check: `state_hash` must be stable across repeated calls on the
/// same unchanged `Universe`.
#[test]
fn world_state_hash_stable_on_same_world() {
    let universe = build_world_for_hash_test(1);
    let h1 = universe.state_hash();
    let h2 = universe.state_hash();
    assert_eq!(h1, h2, "state_hash not stable across calls");
}

/// Sanity check: mutating one `Universe` after they match must cause their
/// hashes to diverge, proving `state_hash` actually observes state.
#[test]
fn world_state_hash_detects_mutation() {
    let mut world_a = build_world_for_hash_test(1);
    let world_b = build_world_for_hash_test(1);

    assert_eq!(world_a.state_hash(), world_b.state_hash());

    // Tick only world_a — its state must now differ from world_b.
    world_a.run();
    assert_ne!(
        world_a.state_hash(),
        world_b.state_hash(),
        "state_hash failed to observe a single-tick divergence"
    );
}

// =========================================================================
// Power Satisfaction Tests
// =========================================================================

/// Tests that factory_satisfaction returns the correct value when network_id is set via builder.
#[test]
fn factory_satisfaction_uses_network_id_from_builder() {
    use factory_core::power::POWER_SCALE;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PRODUCT, 1, 5u16).with_power_consumer(power_node_id, 50))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let factory_id = factory_types::FactoryId::new(0);

    // Verify network_id was resolved from power_node_id
    let config = segment.factory_arrays().config(factory_id).unwrap();
    assert_eq!(config.network_id, Some(network_id.local));

    // Check factory satisfaction with network_satisfactions set
    let mut seg = segment;
    seg.set_network_satisfactions(&[POWER_SCALE]);
    let satisfaction = seg.factory_satisfaction(factory_id);
    assert_eq!(
        satisfaction, POWER_SCALE,
        "Factory should have 100% satisfaction when network has power"
    );
}
