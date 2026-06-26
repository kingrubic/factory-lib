//! Tests for segment execution determinism.
//!
//! These tests verify that segments execute deterministically - running two
//! identical segments tick-by-tick produces identical results.
//!
//! Note: Comparison helpers are available in `tests/common/assertions.rs` if needed.

use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_drone::SpatialSim;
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
    let world = power_node_id.world;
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
        .build_for_world(universe, world)
}

// =========================================================================
// Determinism Tests
// =========================================================================

/// Cycles satisfaction through a fixed sequence so determinism tests
/// exercise variable-power code paths (brownout) instead of only the
/// always-full-power case.
///
/// POWER_SCALE = 1024. The pattern stays within [256, 1024] (deep
/// brownout to full) so factories do not fully stall — these tests call
/// `segment.run()` directly without the Universe-level power-change wake
/// plumbing, so a 0% segment can stay sleeping indefinitely. The brownout
/// path itself (satisfaction < POWER_SCALE) is the hazard class these
/// tests target, exercised via the variable pattern.
fn satisfaction_pattern(tick: u32) -> u64 {
    const PATTERN: [u64; 8] = [
        1024, 768, 512, 256, // ramp down
        512, 768, 1024, 1024, // ramp up
    ];
    PATTERN[(tick as usize) % PATTERN.len()]
}

/// Tests that two identical segments produce identical results when run tick-by-tick.
#[test]
fn segment_determinism_with_power_and_routers() {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    // Create a universe with a power node
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    // The segment has multiple consumers each needing FACTORY_ENERGY_PER_TICK (50) power.
    // We add a passive generator providing GENERATOR_POWER_OUTPUT (1000) power.
    let _gen = universe
        .world_mut(world)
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

    // Run both segments for many ticks. Cycle satisfaction so determinism is
    // exercised under variable power (brownout, stall, wake), not just the
    // always-full-power case. Both segments get the same satisfaction
    // sequence — a deterministic implementation must produce identical
    // state regardless of the fact that satisfaction varies.
    let tick_count = 200;
    for tick in 0..tick_count {
        let sat = satisfaction_pattern(tick);
        segment_a.set_network_satisfactions(&[sat]);
        segment_b.set_network_satisfactions(&[sat]);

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

        // Compare state every tick for the first 50 ticks (where transitions
        // are most likely to surface order-dependence), then every 10 ticks.
        if tick < 50 || tick % 10 == 0 || tick == tick_count - 1 {
            assert!(
                segment_a == segment_b,
                "Segment states diverged at tick {tick} (satisfaction={sat})"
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
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    // The consumer needs FACTORY_ENERGY_PER_TICK (50) power per tick.
    // We add a passive generator providing 1000 power (more than enough).
    let _gen = universe
        .world_mut(world)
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
            .build_for_world(&universe, world)
    };

    let mut segment_a = build_segment(SegmentId::new(0, 0));
    let mut segment_b = build_segment(SegmentId::new(1, 0));

    // Verify initial state
    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 100 ticks under variable satisfaction. Compare every tick
    // (the test is small and per-tick comparison surfaces transient
    // divergences that a sparse sample could miss).
    for tick in 0..100 {
        let sat = satisfaction_pattern(tick);
        segment_a.set_network_satisfactions(&[sat]);
        segment_b.set_network_satisfactions(&[sat]);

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

        assert!(
            segment_a == segment_b,
            "Segment states diverged at tick {tick} (satisfaction={sat})"
        );
    }

    // Final comparison
    assert!(segment_a == segment_b, "Final segment states differ");

    // Verify production happened under variable power. Pattern average
    // satisfaction is ≈ 73%, so expect ~14 items over 100 ticks (5-tick
    // cycle × 0.73 effective ratio = 14.6 cycles). Measured: 13.
    let output_a = segment_a.storages()[1].total_item_count();
    assert!(
        (10..=18).contains(&output_a),
        "Expected ~13 items under variable power (≈73% avg satisfaction × \
         100 ticks / 5-tick cycle), got {output_a}. A regression that \
         bypasses brownout entirely would land near 19; one that stalls \
         the factory would land near 0."
    );
}

/// Tests determinism with router-based distribution.
#[test]
fn segment_determinism_router_distribution() {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Configure the power network with sufficient generation capacity.
    let _gen = universe
        .world_mut(world)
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
            .build_for_world(&universe, world)
    };

    let mut segment_a = build_segment(SegmentId::new(0, 0));
    let mut segment_b = build_segment(SegmentId::new(1, 0));

    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 150 ticks under variable satisfaction.
    for tick in 0..150 {
        let sat = satisfaction_pattern(tick);
        segment_a.set_network_satisfactions(&[sat]);
        segment_b.set_network_satisfactions(&[sat]);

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

        if tick < 50 || tick % 10 == 0 {
            assert!(
                segment_a == segment_b,
                "Segment states diverged at tick {tick} (satisfaction={sat})"
            );
        }
    }

    assert!(segment_a == segment_b, "Final segment states differ");
}

// =========================================================================
// Universe-level state_hash Determinism Tests
// =========================================================================

/// Builds a `Universe` populated with a complex segment driven by the shared
/// power network, suitable for `state_hash` determinism comparisons.
fn build_world_for_hash_test(thread_count: usize) -> (Universe, SpatialSim) {
    let mut universe = Universe::new_with_threads(thread_count);
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();

    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(GENERATOR_POWER_OUTPUT as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(generator, power_node_id)
        .expect("should add passive generator");

    let seg = build_complex_segment(SegmentId::new(0, 0), power_node_id, cfg, &universe);
    spatial
        .add_segment(&mut universe, world, seg)
        .expect("should add segment");

    (universe, spatial)
}

fn run_state_hash_determinism(thread_count: usize) {
    let (mut world_a, mut spatial_a) = build_world_for_hash_test(thread_count);
    let (mut world_b, mut spatial_b) = build_world_for_hash_test(thread_count);

    // Initial hashes must match before any ticks run.
    assert_eq!(
        spatial_a.state_hash(&world_a),
        spatial_b.state_hash(&world_b),
        "initial state_hash differs (threads={thread_count})"
    );

    let tick_count = 500;
    for tick in 0..tick_count {
        spatial_a.tick(&mut world_a);
        spatial_b.tick(&mut world_b);

        let hash_a = spatial_a.state_hash(&world_a);
        let hash_b = spatial_b.state_hash(&world_b);
        assert_eq!(
            hash_a, hash_b,
            "state_hash diverged at tick {tick} (threads={thread_count}): \
             {hash_a:016x} vs {hash_b:016x}"
        );
    }
}

/// State-hash determinism: two `Universe`s constructed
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
    let (universe, spatial) = build_world_for_hash_test(1);
    let h1 = spatial.state_hash(&universe);
    let h2 = spatial.state_hash(&universe);
    assert_eq!(h1, h2, "state_hash not stable across calls");
}

/// Sanity check: mutating one `Universe` after they match must cause their
/// hashes to diverge, proving `state_hash` actually observes state.
#[test]
fn world_state_hash_detects_mutation() {
    let (mut world_a, mut spatial_a) = build_world_for_hash_test(1);
    let (world_b, spatial_b) = build_world_for_hash_test(1);

    assert_eq!(
        spatial_a.state_hash(&world_a),
        spatial_b.state_hash(&world_b)
    );

    // Tick only world_a — its state must now differ from world_b.
    spatial_a.tick(&mut world_a);
    assert_ne!(
        spatial_a.state_hash(&world_a),
        spatial_b.state_hash(&world_b),
        "state_hash failed to observe a single-tick divergence"
    );
}

/// GH #190 Defect 2: the per-world `SpatialSim::world_state_hash` must
/// **seed** a missing per-segment `segment_spatial` entry, not skip it —
/// matching the snapshot/resync extractors (`spatial_snapshot`,
/// `segment_spatial_touching_world`), which seed via
/// `segment_spatial_clone_or_seeded`.
///
/// A segment added through a bare core-only `Universe::add_segment` has no
/// `segment_spatial` entry until the next tick's `reconcile_segment_spatial`
/// seeds it. In that one-tick window the server's per-world checksum must
/// still agree with the per-world state a fresh client rebuilds from the
/// snapshot (which seeds the entry), or the client sees a spurious desync.
/// Here `spatial_a` holds the segment lazily-absent (seeded at hash time)
/// and `spatial_b` holds it physically-present (the paired
/// `SpatialSim::add_segment` seeds it eagerly); the two per-world hashes
/// must be identical. Skip-missing would make `spatial_a` omit the segment
/// and diverge from `spatial_b`.
#[test]
fn world_state_hash_seeds_missing_segment_spatial() {
    // Empty segments (no slot-limited storage) need no config registry.

    // A: bare core-only add — the `SpatialSim` never learns about the
    // segment, so its `segment_spatial` map stays empty (the unseeded edge).
    let mut core_a = Universe::new();
    let world_a = core_a.add_world(factory_spatial::WorldCoords::default());
    let seg_a = SegmentBuilder::new().build_for_world(&core_a, world_a);
    let _seg_a_id = core_a.add_segment(world_a, seg_a).unwrap();
    let spatial_a = SpatialSim::new(); // nothing reconciled → entry absent

    // B: paired add — `SpatialSim::add_segment` seeds the entry eagerly.
    let mut core_b = Universe::new();
    let world_b = core_b.add_world(factory_spatial::WorldCoords::default());
    let seg_b = SegmentBuilder::new().build_for_world(&core_b, world_b);
    let mut spatial_b = SpatialSim::new();
    spatial_b.add_segment(&mut core_b, world_b, seg_b).unwrap();

    // The first segment of each fresh universe gets the same auto-generated
    // SegmentId, and the seeded `SegmentSpatialState` is a deterministic
    // function of that id — so a seed-missing hash of A must equal the
    // physically-present hash of B.
    assert_eq!(
        spatial_a.world_state_hash(&core_a, world_a),
        spatial_b.world_state_hash(&core_b, world_b),
        "world_state_hash must seed a missing segment_spatial entry, matching \
         the snapshot extractors (GH #190 Defect 2)"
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
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PRODUCT, 1, 5u16).with_power_consumer(power_node_id, 50))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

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
