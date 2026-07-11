//! Tests for segment compiled execution mode.
//!
//! These tests verify that compiled mode execution produces identical
//! external outputs to interpreted mode, handles decompilation correctly,
//! and properly responds to power changes.

use super::super::common::{BeltOrderChecker, tick_core, tick_core_sticky, with_segment_mut};
use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_core::world::mutation::FactorySpec;
use factory_core::world::validation::{
    ThroughputRate, ValidationError, validate_compilation_eligibility,
};
use factory_core::world::{
    CompileIntent, CompileTrigger, DecompileReason, STICKY_RECOMPILE_INTERVAL_TICKS, Universe,
};
use factory_types::{
    BeltDistance, BeltSpeed, FactoryId, FactoryRef, FluidType, ItemBatch, ItemType, PowerNodeRef,
    SegmentId, SlotLimitConfigId, WorldId,
};

// Item type constants
const PRODUCT: ItemType = 3;

// Power constants
const GENERATOR_POWER_OUTPUT: u64 = 1000;
const FACTORY_ENERGY_PER_TICK: u64 = 50;

// Timing
const PROCESSOR_CYCLE_TICKS: u16 = 5;

/// Tick a segment `n` times at full power so its executed factories reach a
/// mid-cycle steady state before compiling. The compiled-mode readiness
/// contract (P1 /) rejects compiling over an executed factory sitting at
/// `remaining == 0` (cycle start) — a freshly-built factory starts there — so
/// every compile test must prime first.
fn prime_for_compile(
    segment: &mut factory_core::world::Segment,
    universe: &Universe,
    network_id: factory_types::PowerNetworkRef,
    registry: &SlotLimitConfigRegistry,
    n: usize,
) {
    let config = StackSizeConfig::default();
    for _ in 0..n {
        segment.set_network_satisfactions(&[1024]);
        let net = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[net], &config, registry);
    }
}

/// Tests that an empty segment can be compiled (no factories to execute).
#[test]
fn empty_segment_can_compile() {
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();

    // Empty segment should be compilable (no constraints to violate)
    assert!(!segment.is_compiled());
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(result.is_ok(), "Empty segment should compile: {:?}", result);
    assert!(segment.is_compiled());
}

/// Tests that a single source factory can compile.
#[test]
fn single_source_factory_can_compile() {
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

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        // Factory 0: Power generator (source - no inputs needed from internal)
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Output storage
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Prime to mid-cycle so the executed source is not at remaining==0.
    prime_for_compile(&mut segment, &universe, network_id, &registry, 8);

    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_ok(),
        "Single source factory should compile: {:?}",
        result
    );
    assert!(segment.is_compiled());

    // Verify factory is classified as both source and executed
    let state = segment
        .compiled_state()
        .expect("Should have compiled state");
    assert!(state.is_source(FactoryId::new(0)));
    assert!(state.is_executed(FactoryId::new(0)));
}

/// Regression (review): a segment that stays eligible after a factory is
/// removed must still compile, and the dead slot must appear in neither
/// classification vector.
///
/// A tombstoned slot keeps stale cycle state — `FactoryArrays::remove` resets
/// the config to recipe-less `Default` but leaves `ticks_per_cycle_stored` and
/// `remaining_ticks_in_cycle` untouched. The eligibility path iterated every
/// `0..len()` slot with no liveness guard, so a dead slot: (1) **panicked**
/// `FlowGraph::build` — its stale `ticks_per_cycle > 0` entered the rate-extract
/// branch, which called `output_products()` on the recipe-less config; and,
/// absent that, (2) as an isolated graph node was classified as both a graph
/// source and dest → pulled into the executed set, where an idle removal
/// (`remaining == 0`) tripped `ExecutedFactoryNotSteadyState` (spurious reject
/// citing a dead factory) and a mid-cycle removal rode in as a churned dead
/// entry. The classification now skips tombstones.
#[test]
fn removed_factory_does_not_block_compile() {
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

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Add then remove a stray *recipe-bearing* factory, leaving a tombstoned
    // slot whose config is now recipe-less but whose `ticks_per_cycle_stored`
    // stays stale at 5 — exactly the shape that panicked `FlowGraph::build`.
    // (Recipe-bearing so the panic is attributable to the tombstone, not to a
    // live recipe-less factory.)
    let stray = {
        let mut m = segment.begin_mutation();
        let pending = m.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: PRODUCT,
                quantity: 1,
            }],
            PROCESSOR_CYCLE_TICKS,
            0,
            1,
            cfg,
        ));
        let result = m.commit(&registry).expect("add stray factory");
        result.factory(pending).expect("resolve stray factory id")
    };
    {
        let mut m = segment.begin_mutation();
        m.remove_factory(stray);
        m.commit(&registry).expect("remove stray factory");
    }

    // Prime the real source to mid-cycle, then compile. Before the fix this
    // panicked in `FlowGraph::build`.
    prime_for_compile(&mut segment, &universe, network_id, &registry, 8);
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_ok(),
        "a removed (tombstoned) factory must not block an otherwise-eligible \
         compile: {:?}",
        result
    );
    assert!(segment.is_compiled());

    // The dead slot appears in neither classification vector — so `run_compiled`
    // never churns it and readiness never rejects on its stale cycle state.
    let state = segment.compiled_state().expect("compiled state");
    assert!(
        !state.executed_factories.contains(&stray),
        "tombstoned factory {stray:?} must not be executed: {:?}",
        state.executed_factories
    );
    assert!(
        !state.intermediate_factories.contains(&stray),
        "tombstoned factory {stray:?} must not be a frozen intermediate: {:?}",
        state.intermediate_factories
    );
}

/// Tests that compilation fails when factories are on multiple power networks.
#[test]
fn multiple_networks_prevents_compilation() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_a = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_a = universe
        .network_for_node(power_node_a)
        .expect("power node should have network");
    let power_node_b = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_b = universe
        .network_for_node(power_node_b)
        .expect("power node should have network");

    // Use source factories that don't need storage input (to avoid ProductionDeficit errors)
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        // Factory on network A (source - no inputs)
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_a, FACTORY_ENERGY_PER_TICK),
        )
        // Factory on network B (source - no inputs)
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_b, FACTORY_ENERGY_PER_TICK),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build();

    // Add segment to universe to trigger auto-attach (sets network_id on factory configs)
    universe
        .insert_segment(world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_err(),
        "Multiple networks should prevent compilation"
    );

    let errors = result.unwrap_err();
    assert!(
        errors.iter().any(|e| matches!(
            e,
            factory_core::world::ValidationError::MultipleNetworksInCompiledSegment { .. }
        )),
        "Should have MultipleNetworksInCompiledSegment error, got: {:?}",
        errors
    );
}

/// Tests decompilation when power drops to zero.
#[test]
fn decompile_on_no_power() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Create a segment with a powered factory (one that consumes power).
    // We need: source (generator) -> sink (consumer) to test power-dependent behavior.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .factory(
            FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        .connect_factories(0, 0, 1, 0)
        .build();

    // Add segment to universe to trigger auto-attach (sets network_id on factory configs)
    universe
        .insert_segment(world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    // Initialize network (needed since empty networks start at 0%)
    universe
        .world_mut(network_id.world)
        .unwrap()
        .power_network_mut(network_id)
        .expect("network should exist")
        .update(0, &[]);

    // Run some ticks to prime (let items flow through)
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..20 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Compile the segment
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(result.is_ok(), "Should compile: {:?}", result);
    assert!(segment.is_compiled());

    // Run one tick with full power
    segment.set_network_satisfactions(&[1024]);
    {
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
    }
    assert!(segment.is_compiled(), "Should still be compiled with power");

    // Run a tick with zero power - should decompile
    segment.set_network_satisfactions(&[0]); // No power
    {
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
    }
    assert!(
        !segment.is_compiled(),
        "Should decompile when power is zero"
    );
}

/// Tests that decompilation properly restores state.
#[test]
fn decompile_restores_state() {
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

    // Use a simple source factory that can compile
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Run for a few ticks to prime
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..10 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Compile
    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
        "Should compile"
    );
    assert!(segment.is_compiled());

    // Run a few ticks in compiled mode
    for _ in 0..5 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Manually decompile
    segment.decompile(DecompileReason::UserRequested);
    assert!(!segment.is_compiled(), "Should no longer be compiled");

    // Verify we can continue running in interpreted mode
    let tick_before = segment.current_tick();
    segment.set_network_satisfactions(&[1024]);
    let network_ref = universe
        .world(network_id.world)
        .and_then(|w| w.power_network(network_id))
        .unwrap();
    segment.prepare_sync_bitmaps();
    segment.run(&[network_ref], &config, &registry);
    assert!(
        segment.current_tick() > tick_before,
        "Segment should continue running after decompile"
    );
}

/// Tests that compiled and interpreted modes produce equivalent tick counts.
#[test]
fn compiled_advances_tick_counter() {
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

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Run a few ticks in interpreted mode
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..5 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }
    let tick_after_interpreted = segment.current_tick();

    // Compile
    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );

    // Run 10 ticks in compiled mode
    for _ in 0..10 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Tick should have advanced by 10
    assert_eq!(
        segment.current_tick(),
        tick_after_interpreted + 10,
        "Compiled mode should advance tick counter"
    );
}

/// Tests factory classification in compiled state.
#[test]
fn factory_classification() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build a balanced factory chain where all production rates match:
    // Source(1 product/5 ticks) -> Sink(1 product/5 ticks)
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        // Factory 0: Power generator and source
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: Sink (exit factory)
        .factory(
            FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        .connect_factories(0, 0, 1, 0)
        .build();

    // Add segment to universe to trigger auto-attach (sets network_id on factory configs)
    universe
        .insert_segment(world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    // Initialize network satisfaction (needed since empty networks start at 0%)
    universe
        .world_mut(network_id.world)
        .unwrap()
        .power_network_mut(network_id)
        .expect("network should exist")
        .update(0, &[]);

    // Run to prime (let some products flow through)
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..20 {
        segment.set_network_satisfactions(&[1024]);

        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Compile
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_ok(),
        "Balanced chain should compile: {:?}",
        result
    );

    let state = segment
        .compiled_state()
        .expect("Should have compiled state");

    // Factory 0 (generator/source): should be executed as power generator
    // Factory 1 (sink): should be exit

    // Verify factories are classified
    assert!(
        state.is_executed(FactoryId::new(0)),
        "Generator/source should be executed"
    );

    // Verify power network is captured (note: stored as network_id, not node_id)
    assert_eq!(state.power_network_id, Some(network_id.local));
}

/// Tests that compilation captures the metadata needed for run_compiled.
#[test]
fn compilation_captures_factory_state() {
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

    // Use a balanced source -> sink chain
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Run to prime
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..10 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Compile
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(result.is_ok(), "Should compile: {:?}", result);

    // Verify compiled state exists
    let state = segment
        .compiled_state()
        .expect("Should have compiled state");

    // Executed-factory classification should be populated for non-empty segments.
    assert!(
        !state.executed_factories.is_empty(),
        "should classify at least one factory as executed"
    );

    // Compilation tick should be recorded
    assert!(state.compilation_tick > 0, "Should record compilation tick");
}

/// Tests can_compile returns appropriate validation errors.
#[test]
fn can_compile_reports_errors() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_a = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_a = universe
        .network_for_node(power_node_a)
        .expect("power node should have network");
    let power_node_b = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_b = universe
        .network_for_node(power_node_b)
        .expect("power node should have network");

    // Use source factories on different networks
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_a, FACTORY_ENERGY_PER_TICK),
        )
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_b, FACTORY_ENERGY_PER_TICK),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build();

    // Add segment to universe to trigger auto-attach (sets network_id on factory configs)
    universe
        .insert_segment(world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let segment = segment_arc.lock().unwrap();

    // can_compile should report the same errors as compile
    let result = segment.can_compile(&registry);
    assert!(
        result.is_err(),
        "can_compile should report errors for invalid segment"
    );

    let errors = result.unwrap_err();
    assert!(!errors.is_empty(), "Should have validation errors");
}

/// Tests that already-compiled segment returns Ok from compile().
#[test]
fn compile_idempotent() {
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

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Prime to mid-cycle so the executed source is not at remaining==0.
    prime_for_compile(&mut segment, &universe, network_id, &registry, 8);

    // First compile
    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());

    // Second compile should also succeed (idempotent)
    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());
}

/// Tests TopologyChanged decompile reason.
#[test]
fn decompile_reason_topology_changed() {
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

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    // Prime to mid-cycle so the executed source is not at remaining==0.
    prime_for_compile(&mut segment, &universe, network_id, &registry, 8);

    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());

    // Decompile with TopologyChanged reason
    segment.decompile(DecompileReason::TopologyChanged);
    assert!(!segment.is_compiled());
}

/// Tests that decompile reason Display works correctly.
#[test]
fn decompile_reason_display() {
    use factory_types::FactoryId;

    let reason1 = DecompileReason::NoPower;
    assert!(
        reason1.to_string().contains("zero"),
        "NoPower display: {}",
        reason1
    );

    let reason2 = DecompileReason::TopologyChanged;
    assert!(
        reason2.to_string().to_lowercase().contains("topology"),
        "TopologyChanged display: {}",
        reason2
    );

    let reason3 = DecompileReason::UserRequested;
    assert!(
        reason3.to_string().to_lowercase().contains("user"),
        "UserRequested display: {}",
        reason3
    );

    let reason4 = DecompileReason::SourceInputDepleted {
        factory: FactoryId::new(0),
        item_type: 42,
    };
    assert!(
        reason4.to_string().contains("depleted"),
        "SourceInputDepleted display: {}",
        reason4
    );

    let reason5 = DecompileReason::ExitOutputBlocked {
        factory: FactoryId::new(0),
        item_type: 42,
    };
    assert!(
        reason5.to_string().contains("blocked"),
        "ExitOutputBlocked display: {}",
        reason5
    );
}

/// Tests that a balanced source->sink chain can compile and run.
#[test]
fn balanced_chain_compiles() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Source produces 1 PRODUCT every 5 ticks
    // Sink consumes 1 PRODUCT every 5 ticks
    // This is balanced throughput
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        .factory(
            FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
        )
        .connect_factories(0, 0, 1, 0)
        .build_for_world(&universe, world);

    // Run to let items flow
    let mut checker = BeltOrderChecker::from_segment(&segment);
    for _ in 0..30 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }

    // Compile
    let result = segment.compile(
        &registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_ok(),
        "Balanced chain should compile: {:?}",
        result
    );
    assert!(segment.is_compiled());

    // Run in compiled mode
    for _ in 0..10 {
        segment.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        segment.prepare_sync_bitmaps();
        segment.run(&[network_ref], &config, &registry);
        checker.verify_segment(&segment);
    }
    assert!(
        segment.is_compiled(),
        "Should remain compiled during execution"
    );
}

/// Tests that compiled and interpreted modes produce identical external outputs.
///
/// This is the key equivalence test: run two identical segments, one interpreted
/// and one compiled, and verify they produce the same results.
///
/// Tests that compiled and interpreted modes produce identical outputs.
#[test]
fn compiled_vs_interpreted_output_equivalence() {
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

    // Helper to build a segment with a source factory outputting to storage
    let build_segment = |id: SegmentId| {
        SegmentBuilder::new()
            .with_id(id)
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
            )
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build()
    };

    // Create two identical segments
    let mut interpreted = build_segment(SegmentId::new(0, 0));
    let mut compiled = build_segment(SegmentId::new(1, 0));

    // Run both for initial ticks in interpreted mode to prime
    let prime_ticks = 10;
    let mut checker_interpreted = BeltOrderChecker::from_segment(&interpreted);
    let mut checker_compiled = BeltOrderChecker::from_segment(&compiled);
    for _ in 0..prime_ticks {
        interpreted.set_network_satisfactions(&[1024]);
        compiled.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        interpreted.prepare_sync_bitmaps();
        interpreted.run(&[network_ref], &config, &registry);
        compiled.prepare_sync_bitmaps();
        compiled.run(&[network_ref], &config, &registry);
        checker_interpreted.verify_segment(&interpreted);
        checker_compiled.verify_segment(&compiled);
    }

    // Verify both have same output after priming
    assert_eq!(
        interpreted.storages()[0].total_item_count(),
        compiled.storages()[0].total_item_count(),
        "Segments should have identical outputs after priming"
    );

    // Now compile one segment
    assert!(
        compiled
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
        "Should compile successfully"
    );
    assert!(compiled.is_compiled());
    assert!(!interpreted.is_compiled());

    // Run both for more ticks
    let test_ticks = 50;
    for tick in 0..test_ticks {
        interpreted.set_network_satisfactions(&[1024]);
        compiled.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        interpreted.prepare_sync_bitmaps();
        interpreted.run(&[network_ref], &config, &registry);
        compiled.prepare_sync_bitmaps();
        compiled.run(&[network_ref], &config, &registry);
        checker_interpreted.verify_segment(&interpreted);
        checker_compiled.verify_segment(&compiled);

        // Check output equivalence every 10 ticks
        if tick % 10 == 9 {
            let interpreted_output = interpreted.storages()[0].total_item_count();
            let compiled_output = compiled.storages()[0].total_item_count();
            assert_eq!(
                interpreted_output, compiled_output,
                "Output mismatch at tick {}: interpreted={}, compiled={}",
                tick, interpreted_output, compiled_output
            );
        }
    }

    // Final verification
    let final_interpreted = interpreted.storages()[0].total_item_count();
    let final_compiled = compiled.storages()[0].total_item_count();
    assert_eq!(
        final_interpreted, final_compiled,
        "Final outputs should match: interpreted={}, compiled={}",
        final_interpreted, final_compiled
    );

    // Verify ticks advanced identically
    assert_eq!(
        interpreted.current_tick(),
        compiled.current_tick(),
        "Tick counters should match"
    );

    // Verify some production actually happened
    assert!(final_interpreted > 0, "Should have produced items");
}

/// Tests output equivalence with a more complex balanced chain.
#[test]
fn compiled_vs_interpreted_balanced_chain_equivalence() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build a source -> sink chain where throughput is balanced
    let build_segment = |id: SegmentId| {
        SegmentBuilder::new()
            .with_id(id)
            // Source: produces 1 product per 5 ticks
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
            )
            // Sink: consumes 1 product per 5 ticks
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(power_node_id, FACTORY_ENERGY_PER_TICK),
            )
            .connect_factories(0, 0, 1, 0)
            .build_for_world(&universe, world)
    };

    let mut interpreted = build_segment(SegmentId::new(0, 0));
    let mut compiled = build_segment(SegmentId::new(1, 0));

    // Prime both segments
    let prime_ticks = 30;
    let mut checker_interpreted = BeltOrderChecker::from_segment(&interpreted);
    let mut checker_compiled = BeltOrderChecker::from_segment(&compiled);
    for _ in 0..prime_ticks {
        interpreted.set_network_satisfactions(&[1024]);
        compiled.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        interpreted.prepare_sync_bitmaps();
        interpreted.run(&[network_ref], &config, &registry);
        compiled.prepare_sync_bitmaps();
        compiled.run(&[network_ref], &config, &registry);
        checker_interpreted.verify_segment(&interpreted);
        checker_compiled.verify_segment(&compiled);
    }

    // Compile one
    assert!(
        compiled
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );

    // Run for more ticks
    let test_ticks = 100;
    for _ in 0..test_ticks {
        interpreted.set_network_satisfactions(&[1024]);
        compiled.set_network_satisfactions(&[1024]);
        let network_ref = universe
            .world(network_id.world)
            .and_then(|w| w.power_network(network_id))
            .unwrap();
        interpreted.prepare_sync_bitmaps();
        interpreted.run(&[network_ref], &config, &registry);
        compiled.prepare_sync_bitmaps();
        compiled.run(&[network_ref], &config, &registry);
        checker_interpreted.verify_segment(&interpreted);
        checker_compiled.verify_segment(&compiled);
    }

    // Verify tick equivalence
    assert_eq!(
        interpreted.current_tick(),
        compiled.current_tick(),
        "Tick counters should match after {} ticks",
        prime_ticks + test_ticks
    );
}

// =============================================================================
// Compiled-mode correctness tests:
//   * source-input drain
//   * brownout decompile
//   * mutation-driven decompile
//   * exit-output blocked pre-check
//   * mixed external+internal I/O rejection
//   * multi-storage attribution
//   * net-inventory conservation across compile/decompile
// =============================================================================

const FUEL_TYPE: ItemType = 7;
const FOO: ItemType = 11;
const BAR: ItemType = 12;

/// Bundle of universe + power node + slot-limit registry used by every test
/// in this module, so each test doesn't repeat the 15-line setup at the top.
struct TestSetup {
    universe: Universe,
    world: factory_types::WorldId,
    power_node: factory_types::PowerNodeRef,
    network: factory_types::PowerNetworkRef,
    config: StackSizeConfig,
    registry: SlotLimitConfigRegistry,
    cfg: factory_types::SlotLimitConfigId,
}

fn make_test_setup() -> TestSetup {
    let config = StackSizeConfig::default();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let network = universe
        .network_for_node(power_node)
        .expect("power node should have network");
    TestSetup {
        universe,
        world,
        power_node,
        network,
        config,
        registry,
        cfg,
    }
}

/// Drive a power network through one no-consumer/no-producer update so its
/// per-tick satisfaction snapshot is initialised.
fn prime_network(universe: &mut Universe, network_id: factory_types::PowerNetworkRef) {
    universe
        .world_mut(network_id.world)
        .unwrap()
        .power_network_mut(network_id)
        .expect("network should exist")
        .update(0, &[]);
}

/// Run a single tick on `segment` against the given network at `satisfaction`.
fn tick_with_sat(segment: &mut factory_core::world::Segment, setup: &TestSetup, satisfaction: u64) {
    segment.set_network_satisfactions(&[satisfaction]);
    let net = setup
        .universe
        .world(setup.network.world)
        .and_then(|w| w.power_network(setup.network))
        .unwrap();
    segment.prepare_sync_bitmaps();
    segment.run(&[net], &setup.config, &setup.registry);
}

/// Run `n` ticks at full satisfaction.
fn tick_n(segment: &mut factory_core::world::Segment, setup: &TestSetup, n: usize) {
    for _ in 0..n {
        tick_with_sat(segment, setup, 1024);
    }
}

/// Total item count across every location a segment can hold items: storage
/// slots, all connection buffers (which include factory input/output buffers),
/// and all belts. For source-only fixtures — no processors, so no mid-cycle
/// recipe state hiding items — this captures every item, making it an exact
/// conservation oracle across the compile/decompile boundary.
fn full_inventory(seg: &factory_core::world::Segment) -> u32 {
    let storage: u32 = seg.storages().iter().map(|s| s.total_item_count()).sum();
    let buffers: u32 = (0..seg.connection_buffers().len())
        .map(|i| {
            seg.connection_buffers()
                .buffered_item_count(factory_types::ConnectionBufferId::new(i as u16))
                as u32
        })
        .sum();
    let belts: u32 = seg.belts().iter().map(|b| b.item_count() as u32).sum();
    storage + buffers + belts
}

/// Brownout (satisfaction below 100% but above 0) must trigger decompile —
/// a compiled segment that stays compiled under partial satisfaction would
/// silently advance at full speed.
#[test]
fn decompile_on_brownout() {
    let mut s = make_test_setup();

    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .factory(
            FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(s.power_node, FACTORY_ENERGY_PER_TICK),
        )
        .connect_factories(0, 0, 1, 0)
        .build();

    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    prime_network(&mut s.universe, s.network);
    tick_n(&mut segment, &s, 15);

    assert!(
        segment
            .compile(
                &s.registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());

    // 50% satisfaction is strictly less than full → must decompile under the
    // 'any brownout' rule.
    tick_with_sat(&mut segment, &s, 512);

    assert!(
        !segment.is_compiled(),
        "brownout (sat=512) must decompile under the 'any brownout' rule"
    );
}

/// `ExitOutputBlocked` fires when the pre-push check spots a blocked
/// external storage on an exit path, before the actual push is attempted.
///
/// Uses a 1-slot storage prefilled with a *different* item type to engineer
/// the block: stack-limit configs in tests use `unlimited`, so we can't fill
/// a slot to its limit, but a single slot holding the wrong item type rejects
/// any push of a different type.
#[test]
fn decompile_on_exit_output_blocked() {
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::{
        BuilderBeltEndpointRef, BuilderPendingEdgeSpec, StorageSpec,
    };

    let mut s = make_test_setup();

    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .build();

    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    // 1-slot storage already holding a different item type. Any PRODUCT push
    // can neither merge nor place — pre-push check returns false.
    {
        let mut mutation = segment.begin_mutation();
        let storage_id = mutation.add_storage(StorageSpec::with_contents(
            1,
            s.cfg,
            vec![Stack::new(BAR, 1)],
        ));
        let _belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::factory(FactoryId::new(0), 0),
            to: BuilderBeltEndpointRef::pending_storage(storage_id),
            belt_length: 128,
            belt_speed: 128,
        });
        mutation.commit(&s.registry).expect("commit failed");
    }

    prime_network(&mut s.universe, s.network);

    // Prime a couple ticks so the source is mid-cycle (not at remaining==0),
    // but fewer than a full cycle so it hasn't yet completed into (and stalled
    // on) the blocked storage. The block is a runtime concern surfaced by
    // `run_compiled`, not a compile-time rejection.
    tick_n(&mut segment, &s, 2);

    let result = segment.compile(
        &s.registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_ok(),
        "should compile even with a blocked exit storage: {:?}",
        result
    );

    // Run until the source factory completes a cycle and tries to push.
    for _ in 0..(PROCESSOR_CYCLE_TICKS as usize + 2) {
        if !segment.is_compiled() {
            break;
        }
        tick_with_sat(&mut segment, &s, 1024);
    }

    assert!(
        !segment.is_compiled(),
        "compiled mode should decompile when the exit storage is blocked"
    );
}

/// Unit-level coverage for the `Storage::take_items_of_type` primitive that
/// `run_compiled` uses for the source-input drain.
///
/// We can't easily exercise the full `SourceInputDepleted` decompile path in
/// an end-to-end test because the throughput validator rejects "factory
/// consuming from a prefilled storage with no upstream factory" segments
/// (storage has no production rate the validator recognises). The runtime
/// drain check is the load-bearing piece and is verified here directly.
#[test]
fn storage_take_items_of_type_returns_false_when_short() {
    use factory_core::logistics::{SlotLimitConfig, Stack, Storage};
    let mut registry = SlotLimitConfigRegistry::new();
    let cfg = registry.add(SlotLimitConfig::unlimited());

    // Storage with 3 FUEL_TYPE.
    let mut storage = Storage::with_contents(100, cfg, vec![Stack::new(FUEL_TYPE, 3)]);

    // Asking for less than available: succeeds, drains exactly the requested amount.
    assert!(storage.take_items_of_type(FUEL_TYPE, 2));
    assert_eq!(storage.item_count(FUEL_TYPE), 1);

    // Asking for more than available: fails, leaves storage unchanged.
    assert!(!storage.take_items_of_type(FUEL_TYPE, 5));
    assert_eq!(storage.item_count(FUEL_TYPE), 1);

    // Different item type: also fails atomically.
    assert!(!storage.take_items_of_type(PRODUCT, 1));
    assert_eq!(storage.item_count(FUEL_TYPE), 1);

    // Drain to exact zero.
    assert!(storage.take_items_of_type(FUEL_TYPE, 1));
    assert_eq!(storage.item_count(FUEL_TYPE), 0);
}

/// Any non-empty mutation on a compiled segment must auto-decompile before
/// the change is applied, and the post-decompile segment must
/// stay tickable: factories must continue to advance phases / complete
/// cycles, and the new entity from the mutation must be present.
#[test]
fn mutation_decompiles_compiled_segment() {
    use factory_core::world::mutation::StorageSpec;

    let mut s = make_test_setup();

    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, s.cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    prime_network(&mut s.universe, s.network);

    // Run interpreted to prime, then compile, then run a few compiled ticks
    // so we have non-trivial state that decompile must preserve.
    tick_n(&mut segment, &s, 10);
    assert!(
        segment
            .compile(
                &s.registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());
    tick_n(&mut segment, &s, 5);

    let storage_count_pre_mutation = segment.storage_count();
    let inventory_pre_mutation: u32 = segment
        .storages()
        .iter()
        .map(|st| st.total_item_count())
        .sum();
    let tick_pre_mutation = segment.current_tick();

    // Apply a mutation: add a fresh standalone storage. This must auto-
    // decompile before the storage is added.
    {
        let mut mutation = segment.begin_mutation();
        let _new_storage = mutation.add_storage(StorageSpec::new(100, s.cfg));
        mutation.commit(&s.registry).expect("commit should succeed");
    }

    // Decompiled.
    assert!(
        !segment.is_compiled(),
        "any non-empty mutation must auto-decompile"
    );

    // The new storage really did land.
    assert_eq!(
        segment.storage_count(),
        storage_count_pre_mutation + 1,
        "mutation should have added one storage despite the auto-decompile"
    );

    // Inventory hasn't been clobbered by the decompile path (the new storage
    // starts empty so totals don't change).
    let inventory_post_mutation: u32 = segment
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();
    assert_eq!(
        inventory_post_mutation, inventory_pre_mutation,
        "decompile must preserve existing inventory"
    );

    // Ticking after decompile actually advances the simulation.
    tick_n(&mut segment, &s, PROCESSOR_CYCLE_TICKS as usize + 1);
    assert!(
        segment.current_tick() > tick_pre_mutation,
        "tick counter must advance under interpreted mode after decompile"
    );
    let inventory_after_running: u32 = segment
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();
    assert!(
        inventory_after_running > inventory_pre_mutation,
        "factory must continue completing cycles after decompile (inventory \
         pre={inventory_pre_mutation}, post-tick={inventory_after_running})"
    );
}

/// An empty (no-op) mutation must NOT decompile — there's nothing to invalidate.
#[test]
fn empty_mutation_does_not_decompile() {
    let s = make_test_setup();
    // A lone source with no consumer would now reject (internal-flow surplus);
    // give it an external output storage so the segment is balanced, and prime
    // it to mid-cycle so the executed source is not at remaining==0.
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS))
        .storage(1000, s.cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    tick_n(&mut segment, &s, 8);

    assert!(
        segment
            .compile(
                &s.registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    assert!(segment.is_compiled());

    let mutation = segment.begin_mutation();
    mutation
        .commit(&s.registry)
        .expect("empty commit should succeed");

    assert!(
        segment.is_compiled(),
        "empty commits must leave compiled state intact"
    );
}

/// Mixed external+internal I/O on the same side of an executed factory is
/// rejected at compile time: recipe-quantity attribution is otherwise
/// under-determined (closes B1a).
#[test]
fn mixed_external_internal_io_rejected() {
    let mut s = make_test_setup();

    // Factory A (source: produces FOO, no inputs).
    // Factory B (sink: consumes FOO and BAR, no outputs) — mixed inputs:
    //   slot 0 is fed by A (internal), slot 1 is fed by Storage (external).
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(FOO, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .factory(
            FactoryBuilder::sink(vec![(FOO, 1), (BAR, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(s.power_node, FACTORY_ENERGY_PER_TICK),
        )
        .storage(1000, s.cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_storage_to_factory(0, 1, 1)
        .build();

    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    let result = segment.compile(
        &s.registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(result.is_err(), "mixed I/O should reject compilation");
    let errors = result.unwrap_err();
    assert!(
        errors.iter().any(|e| matches!(
            e,
            factory_core::world::ValidationError::MixedExternalInternalIO {
                factory: _,
                on_input_side: true,
            }
        )),
        "expected MixedExternalInternalIO on input side, got {:?}",
        errors
    );
}

/// Multiple external storage edges to the same factory slot are rejected at
/// compile time as ambiguous attribution (closes part of B1b).
#[test]
fn ambiguous_external_io_rejected() {
    let mut s = make_test_setup();

    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::sink(vec![(FOO, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .storage(1000, s.cfg)
        .storage(1000, s.cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_storage_to_factory(1, 0, 0)
        .build();

    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    let result = segment.compile(
        &s.registry,
        factory_core::world::CompileTrigger::UserRequested,
    );
    assert!(
        result.is_err(),
        "two storages on the same input slot should reject"
    );
    let errors = result.unwrap_err();
    assert!(
        errors.iter().any(|e| matches!(
            e,
            factory_core::world::ValidationError::AmbiguousExternalIO {
                slot_index: 0,
                on_input_side: true,
                ..
            }
        )),
        "expected AmbiguousExternalIO on input slot 0, got {:?}",
        errors
    );
}

/// An executed factory with an externally-attributed output side must have
/// EVERY recipe output slot storage-wired: an unwired sibling slot
/// has no internal edge (so `MixedExternalInternalIO` stays silent) and the
/// external attribution excludes the whole production side from the balance
/// domain (so `ProductionSurplus` stays silent) — yet `run_compiled` pushes
/// only attributed slots, silently dropping the unwired product every cycle.
#[test]
fn unwired_sibling_output_slot_rejected() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();

    // FOO (slot 0) → storage; BAR (slot 1) left with no edge at all.
    let unwired = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::processor(
            vec![],
            vec![(FOO, 1), (BAR, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();
    let errors = validate_compilation_eligibility(&unwired, &registry).errors;
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::InsufficientOutputConnections { products, available, .. }
                if products.as_slice() == [(BAR, 1)] && available.as_slice() == [(FOO, 1)]
        )),
        "unwired sibling output slot must reject with InsufficientOutputConnections \
         naming BAR as unwired and FOO as attributed, got {:?}",
        errors
    );

    // Control: the SAME factory with both outputs storage-wired must not
    // trip the completeness check — proving the gate doesn't over-fire.
    let wired = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::processor(
            vec![],
            vec![(FOO, 1), (BAR, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .edge(EdgeSpec::new(
            Endpoint::factory_port(0, 1),
            Endpoint::storage(1),
        ))
        .build();
    let errors = validate_compilation_eligibility(&wired, &registry).errors;
    assert!(
        !errors.iter().any(|e| matches!(
            e,
            ValidationError::InsufficientOutputConnections { .. }
                | ValidationError::InsufficientInputConnections { .. }
        )),
        "fully-wired two-output factory must pass the completeness check, got {:?}",
        errors
    );
}

/// The input-side twin of `unwired_sibling_output_slot_rejected`:
/// an unwired input slot on a storage-fed factory escapes the balance domain
/// the same way, and `run_compiled` drains only attributed slots — the
/// missing input would be conjured from nothing every completed cycle.
#[test]
fn unwired_sibling_input_slot_rejected() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();

    // Storage → FOO (slot 0); BAR (slot 1) left with no edge at all.
    let unwired = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::sink(
            vec![(FOO, 1), (BAR, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .build();
    let errors = validate_compilation_eligibility(&unwired, &registry).errors;
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::InsufficientInputConnections { required, available, .. }
                if required.as_slice() == [(BAR, 1)] && available.as_slice() == [(FOO, 1)]
        )),
        "unwired sibling input slot must reject with InsufficientInputConnections \
         naming BAR as unwired and FOO as attributed, got {:?}",
        errors
    );

    // Control: both inputs storage-fed must not trip the completeness check.
    let wired = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::sink(
            vec![(FOO, 1), (BAR, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_storage_to_factory(1, 0, 1)
        .build();
    let errors = validate_compilation_eligibility(&wired, &registry).errors;
    assert!(
        !errors.iter().any(|e| matches!(
            e,
            ValidationError::InsufficientOutputConnections { .. }
                | ValidationError::InsufficientInputConnections { .. }
        )),
        "fully-fed two-input factory must pass the completeness check, got {:?}",
        errors
    );
}

/// Net inventory across all storages must be preserved across a
/// compile → tick* → decompile → tick* cycle, matching what fully-interpreted
/// execution produces.
#[test]
fn conservation_through_compile_decompile_cycle() {
    let s = make_test_setup();

    // Source factory pushing PRODUCT to an external storage. Balanced cycle
    // means each cycle adds exactly one PRODUCT to the storage.
    let build = |id: SegmentId| {
        SegmentBuilder::new()
            .with_id(id)
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
            )
            .storage(1000, s.cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&s.universe, s.world)
    };

    let mut interpreted = build(SegmentId::new(0, 0));
    let mut compiled = build(SegmentId::new(1, 0));

    let total_inventory = |seg: &factory_core::world::Segment| -> u32 {
        seg.storages().iter().map(|s| s.total_item_count()).sum()
    };

    // Phase 1: prime both with interpreted execution.
    for _ in 0..15 {
        tick_with_sat(&mut interpreted, &s, 1024);
        tick_with_sat(&mut compiled, &s, 1024);
    }

    // Phase 2: compile one. The other stays interpreted as the oracle.
    assert!(
        compiled
            .compile(
                &s.registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );

    // Phase 3: run K compiled ticks, K matching interpreted ticks.
    let k_ticks = 30;
    for _ in 0..k_ticks {
        tick_with_sat(&mut interpreted, &s, 1024);
        tick_with_sat(&mut compiled, &s, 1024);
    }

    // Phase 4: decompile and run M more interpreted ticks on both.
    compiled.decompile(DecompileReason::UserRequested);
    for _ in 0..15 {
        tick_with_sat(&mut interpreted, &s, 1024);
        tick_with_sat(&mut compiled, &s, 1024);
    }

    // The total inventory across all storages must match. Per-storage
    // detail and belt residency may differ; that's expected per the contract.
    assert_eq!(
        total_inventory(&interpreted),
        total_inventory(&compiled),
        "net inventory must match across compile/decompile boundary"
    );
}

// =============================================================================
// core-conservation-hardening tests: T1–T5.
//
// These exercise the hardened validator + runtime introduced by P1: real
// frozen intermediates, exact per-component balance, resurrected
// StorageOverflow, the readiness/research/cross-segment rejects, and the
// power-topology decompile hook.
// =============================================================================

const RAW: ItemType = 20;
const MID: ItemType = 21;
const GOO: ItemType = 22;
const FIN: ItemType = 23;

/// Tick an *unpowered* segment `n` times. With no powered factories the
/// compiled power-network id is `None`, so `run_compiled` skips the brownout
/// gate — letting these tests drive deep chains without a power grid.
fn tick_unpowered(
    segment: &mut factory_core::world::Segment,
    config: &StackSizeConfig,
    registry: &SlotLimitConfigRegistry,
    n: usize,
) {
    for _ in 0..n {
        segment.prepare_sync_bitmaps();
        segment.run(&[], config, registry);
    }
}

/// Deep-chain conservation with real frozen intermediates.
///
/// `source(RAW) → procA(RAW→MID) → procB(MID→GOO) → procC(GOO→FIN) → storage`,
/// balanced 1:1 at cycle 5. `procC` touches the storage so it is an executed
/// exit; `source` is an executed graph-source; `procA`/`procB` are genuine
/// frozen intermediates. Twin segments (one compiled, one interpreted) must
/// agree on net storage inventory through compile → tick* → decompile → tick*,
/// and the frozen intermediates must not advance while compiled.
#[test]
fn deep_chain_conservation_with_frozen_intermediates() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let config = StackSizeConfig::default();

    let build = |id: SegmentId| {
        SegmentBuilder::new()
            .with_id(id)
            .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
            .factory(FactoryBuilder::processor(
                vec![(RAW, 1)],
                vec![(MID, 1)],
                PROCESSOR_CYCLE_TICKS,
            ))
            .factory(FactoryBuilder::processor(
                vec![(MID, 1)],
                vec![(GOO, 1)],
                PROCESSOR_CYCLE_TICKS,
            ))
            .factory(FactoryBuilder::processor(
                vec![(GOO, 1)],
                vec![(FIN, 1)],
                PROCESSOR_CYCLE_TICKS,
            ))
            .storage(1000, cfg)
            .connect_factories(0, 0, 1, 0)
            .connect_factories(1, 0, 2, 0)
            .connect_factories(2, 0, 3, 0)
            .connect_factory_to_storage(3, 0)
            .build()
    };

    let mut interpreted = build(SegmentId::new(0, 0));
    let mut compiled = build(SegmentId::new(1, 0));

    // Prime both to steady state (chain fully filled and cycling).
    tick_unpowered(&mut interpreted, &config, &registry, 40);
    tick_unpowered(&mut compiled, &config, &registry, 40);

    let proc_a = FactoryId::new(1);
    let proc_b = FactoryId::new(2);

    assert!(
        compiled
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
        "balanced deep chain should compile: {:?}",
        compiled.can_compile(&registry)
    );
    let state = compiled.compiled_state().expect("compiled");
    assert!(
        state.is_intermediate(proc_a) && state.is_intermediate(proc_b),
        "procA/procB must be frozen intermediates"
    );
    assert!(
        state.is_executed(FactoryId::new(0)) && state.is_executed(FactoryId::new(3)),
        "source and the storage-touching exit must be executed"
    );

    let frozen_a = compiled.factory_arrays().remaining_ticks_in_cycle(proc_a);

    // Run both for K compiled ticks (a multiple of the cycle).
    tick_unpowered(&mut interpreted, &config, &registry, 30);
    tick_unpowered(&mut compiled, &config, &registry, 30);

    assert!(compiled.is_compiled(), "should remain compiled");
    assert_eq!(
        compiled.factory_arrays().remaining_ticks_in_cycle(proc_a),
        frozen_a,
        "frozen intermediate must not advance during compiled execution"
    );

    // Decompile and run both for M more interpreted ticks.
    compiled.decompile(DecompileReason::UserRequested);
    tick_unpowered(&mut interpreted, &config, &registry, 20);
    tick_unpowered(&mut compiled, &config, &registry, 20);

    let inv = |s: &factory_core::world::Segment| -> u32 {
        s.storages().iter().map(|st| st.total_item_count()).sum()
    };
    assert!(inv(&interpreted) > 0, "chain should have produced FIN");
    assert_eq!(
        inv(&interpreted),
        inv(&compiled),
        "net storage inventory must match across the compile/decompile boundary"
    );
}

/// Exact per-component balance, both directions.
///
/// Uses `validate_compilation_eligibility` directly so the balance verdict is
/// isolated from the (un-primed) readiness rejection. Surplus rejects, a
/// segment-wide-balanced pair of disjoint same-item sub-flows rejects
/// per-component, and a demand-adaptive round-robin split accepts.
#[test]
fn balance_rejects_surplus() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    // source produces 3 X / cycle, sink consumes 2 X / cycle → surplus.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS))
        .connect_factories(0, 0, 1, 0)
        .build();
    let errors = validate_compilation_eligibility(&segment, &registry).errors;
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::ProductionSurplus { item_type: RAW, .. })),
        "surplus (produce 3, consume 2) must reject with ProductionSurplus, got: {:?}",
        errors
    );
}

#[test]
fn balance_rejects_disjoint_same_item_components() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    // Two disjoint sub-flows of the SAME item, segment-wide balanced (3 == 3):
    //   comp1: srcA(2 X) → sinkB(1 X)   → surplus +1
    //   comp2: srcC(1 X) → sinkD(2 X)   → deficit -1
    // A segment-wide sum would (wrongly) pass; per-component must reject both.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 2, PROCESSOR_CYCLE_TICKS)) // 0 srcA
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS)) // 1 sinkB
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS)) // 2 srcC
        .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS)) // 3 sinkD
        .connect_factories(0, 0, 1, 0)
        .connect_factories(2, 0, 3, 0)
        .build();
    let errors = validate_compilation_eligibility(&segment, &registry).errors;
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::ProductionSurplus { .. })),
        "the surplus component must reject, got: {:?}",
        errors
    );
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::ProductionDeficit { .. })),
        "the deficit component must reject (per-component, not segment-wide), got: {:?}",
        errors
    );
}

#[test]
fn balance_accepts_demand_adaptive_split() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    // produce 3 → round-robin router → consume 1 + consume 2 (total 3).
    // An even-split rule would falsely reject; demand-sum accepts.
    let balanced = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS)) // 0
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS)) // 1
        .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS)) // 2
        .balancer(
            [Endpoint::factory(0)],
            0,
            [Endpoint::factory(1), Endpoint::factory(2)],
        )
        .build();
    let errors = validate_compilation_eligibility(&balanced, &registry).errors;
    assert!(
        !errors.iter().any(|e| matches!(
            e,
            ValidationError::ProductionSurplus { .. } | ValidationError::ProductionDeficit { .. }
        )),
        "demand-adaptive round-robin split (3 → 1+2) must pass balance + router-mode, got: {:?}",
        errors
    );

    // Bidirectional check: the SAME topology with consume 1 + consume 1 (total
    // 2 < 3) must reject — proving the balance check actually bites.
    let unbalanced = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS))
        .balancer(
            [Endpoint::factory(0)],
            0,
            [Endpoint::factory(1), Endpoint::factory(2)],
        )
        .build();
    let errors = validate_compilation_eligibility(&unbalanced, &registry).errors;
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::ProductionSurplus { .. })),
        "under-consumed split (3 → 1+1) must reject with ProductionSurplus, got: {:?}",
        errors
    );
}

// per-edge demand-attributed belt validation.
//
// Belt capacity is `speed / ITEM_SIZE` items/tick, and speed is a `u8`, so the
// max belt capacity is 1 item/tick and a sub-`ITEM_SIZE` speed is a 0-capacity
// belt. With sub-1/tick branch rates the only way to under-provision a single
// branch is a 0-capacity belt — that is what `SLOW_BELT` builds.
const SLOW_BELT: BeltSpeed = 64; // 64 / 128 = 0 items/tick
const BELT_LEN: BeltDistance = 128;

/// bidirectional twin of `balance_accepts_demand_adaptive_split`: the same
/// balanced `produce 3 → round-robin router → consume 1 + consume 2` fan-out,
/// but the `consume 2` branch's router-OUTPUT belt is too slow for its
/// demand-attributed flow. Pre-a router-output belt was assigned a bogus
/// zero requirement (`total_production_at(Router) == 0`), so a belt-bottlenecked
/// fan-out compiled and ran at nominal; the demand-attributed model now checks
/// that branch against exactly its demand (2 items / 5 ticks).
#[test]
fn belt_rejects_undersized_router_output_branch() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();

    // out (factory 2, demand 2/5) fed by a 0-capacity router-output belt.
    let starved = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS)) // 0
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS)) // 1
        .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS)) // 2
        .edge(EdgeSpec::factory_to_router_rr(0, 0)) // source → router (full speed)
        .edge(EdgeSpec::router_rr_to_factory(0, 1)) // router → consume-1 (full speed)
        .edge(EdgeSpec::router_rr_to_factory(0, 2).with_belt(BELT_LEN, SLOW_BELT)) // starved branch
        .build();

    let errors = validate_compilation_eligibility(&starved, &registry).errors;
    let (required, capacity) = errors
        .iter()
        .find_map(|e| match e {
            ValidationError::BeltSpeedInsufficient {
                required, capacity, ..
            } => Some((*required, *capacity)),
            _ => None,
        })
        .unwrap_or_else(|| {
            panic!(
                "undersized router-output belt must reject with BeltSpeedInsufficient, got: {:?}",
                errors
            )
        });
    // Demand-adaptive, not even split: the branch carries EXACTLY consume-2's
    // demand (2/5), not an even (1+2)/2 = 1.5/5. Assert both directions of
    // rational equality so an even-split model (1.5/5) would fail here.
    let branch_demand = ThroughputRate::new(2, PROCESSOR_CYCLE_TICKS as u64);
    assert!(
        required.can_satisfy(&branch_demand) && branch_demand.can_satisfy(&required),
        "router-output flow must be demand-adaptive (2/5), got required {:?}",
        required
    );
    assert_eq!(capacity.items, 0, "the starved branch belt is 0-capacity");

    // Adequate belts (all full speed) → no belt error, i.e. exactly the
    // acceptance of `balance_accepts_demand_adaptive_split`.
    let adequate = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS))
        .balancer(
            [Endpoint::factory(0)],
            0,
            [Endpoint::factory(1), Endpoint::factory(2)],
        )
        .build();
    let errors = validate_compilation_eligibility(&adequate, &registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "adequate belts must not produce a belt error, got: {:?}",
        errors
    );
}

/// fan-in mirror: two producers feed one round-robin router that feeds one
/// consumer, with the larger producer's router-INPUT belt too slow. Each
/// router-input belt carries its own producer's contribution (per producer, not
/// the summed router throughput), so the starved branch is checked against 2/5,
/// not 3/5.
#[test]
fn belt_rejects_undersized_router_input_branch() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();

    // p0 (2/5) and p1 (1/5) → router → consumer (3/5); p0's input belt starved.
    let starved = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 2, PROCESSOR_CYCLE_TICKS)) // 0
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS)) // 1
        .factory(FactoryBuilder::sink(vec![(RAW, 3)], PROCESSOR_CYCLE_TICKS)) // 2
        .edge(EdgeSpec::factory_to_router_rr(0, 0).with_belt(BELT_LEN, SLOW_BELT)) // starved
        .edge(EdgeSpec::factory_to_router_rr(1, 0)) // full speed
        .edge(EdgeSpec::router_rr_to_factory(0, 2)) // full speed
        .build();

    let errors = validate_compilation_eligibility(&starved, &registry).errors;
    let required = errors
        .iter()
        .find_map(|e| match e {
            ValidationError::BeltSpeedInsufficient { required, .. } => Some(*required),
            _ => None,
        })
        .unwrap_or_else(|| {
            panic!(
                "undersized router-input belt must reject with BeltSpeedInsufficient, got: {:?}",
                errors
            )
        });
    // Per-producer attribution: p0's input belt carries p0's OWN rate (2/5),
    // not the router's summed 3/5 throughput.
    let p0_rate = ThroughputRate::new(2, PROCESSOR_CYCLE_TICKS as u64);
    assert!(
        required.can_satisfy(&p0_rate) && p0_rate.can_satisfy(&required),
        "router-input belt must carry its producer's rate (2/5), got {:?}",
        required
    );

    // Adequate belts → no belt error.
    let adequate = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 2, PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
        .factory(FactoryBuilder::sink(vec![(RAW, 3)], PROCESSOR_CYCLE_TICKS))
        .edge(EdgeSpec::factory_to_router_rr(0, 0))
        .edge(EdgeSpec::factory_to_router_rr(1, 0))
        .edge(EdgeSpec::router_rr_to_factory(0, 2))
        .build();
    let errors = validate_compilation_eligibility(&adequate, &registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "adequate belts must not produce a belt error, got: {:?}",
        errors
    );
}

/// Router-chain flow attribution must follow topology, not router allocation
/// order. Both shapes use the public builder API to construct the same
/// `source → router → router → consumer` topology; only the router IDs differ.
/// The final 0-capacity belt must be rejected in both directions.
#[test]
fn belt_router_chain_is_node_order_independent() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();

    let build = |upstream_router: usize, downstream_router: usize| {
        SegmentBuilder::new()
            .with_id(SegmentId::new(0, 0))
            .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
            .factory(FactoryBuilder::sink(vec![(RAW, 1)], PROCESSOR_CYCLE_TICKS))
            .edge(EdgeSpec::factory_to_router_rr(0, upstream_router))
            .edge(EdgeSpec::router_to_router(
                upstream_router,
                RouterPortKind::RoundRobin,
                downstream_router,
                RouterPortKind::RoundRobin,
            ))
            .edge(
                EdgeSpec::router_rr_to_factory(downstream_router, 1).with_belt(BELT_LEN, SLOW_BELT),
            )
            .build()
    };

    for (label, segment) in [
        ("forward router IDs", build(0, 1)),
        ("reverse router IDs", build(1, 0)),
    ] {
        let errors = validate_compilation_eligibility(&segment, &registry).errors;
        assert!(
            errors
                .iter()
                .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
            "{label}: the undersized router-chain output must reject, got: {errors:?}"
        );
    }
}

/// chain through a router: `source → router → processor → storage`. The
/// router→processor belt is a router OUTPUT — under-speeding it rejects (the
/// pre-zero requirement would have let it slide), adequate belts accept.
#[test]
fn belt_chain_through_router() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();

    let build = |slow_out: bool| {
        let router_out = if slow_out {
            EdgeSpec::router_rr_to_factory(0, 1).with_belt(BELT_LEN, SLOW_BELT)
        } else {
            EdgeSpec::router_rr_to_factory(0, 1)
        };
        SegmentBuilder::new()
            .with_id(SegmentId::new(0, 0))
            .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS)) // 0
            .factory(FactoryBuilder::processor(
                vec![(RAW, 1)],
                vec![(MID, 1)],
                PROCESSOR_CYCLE_TICKS,
            )) // 1
            .storage(1000, cfg)
            .edge(EdgeSpec::factory_to_router_rr(0, 0)) // source → router
            .edge(router_out) // router → processor
            .connect_factory_to_storage(1, 0) // processor → storage
            .build()
    };

    let starved = build(true);
    let errors = validate_compilation_eligibility(&starved, &registry).errors;
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "under-speeding the router→processor belt must reject, got: {:?}",
        errors
    );

    let adequate = build(false);
    let errors = validate_compilation_eligibility(&adequate, &registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "adequate belts must not produce a belt error, got: {:?}",
        errors
    );
}

/// flow assignment on a material cycle: a balanced 2-cycle (`A→B` on
/// RAW, `B→A` on MID) must not hang the validator, and — every belt carrying a
/// sub-1/tick flow — must produce NO spurious belt error (the cycle is
/// rejected for lacking a source/dest, not for belts). Factories are terminal
/// sinks in the demand trace, so a factory-level cycle never recurses it; the
/// relay-level (router/storage) cycle discipline is pinned by
/// `belt_demand_trace_immune_to_cycle_cut_poisoning`.
#[test]
fn belt_cycle_is_visited_set_safe() {
    let (registry, _cfg) = SlotLimitConfigRegistry::with_unlimited();
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        // A: MID → RAW ; B: RAW → MID. A→B carries RAW, B→A carries MID.
        .factory(FactoryBuilder::processor(
            vec![(MID, 1)],
            vec![(RAW, 1)],
            PROCESSOR_CYCLE_TICKS,
        )) // 0 = A
        .factory(FactoryBuilder::processor(
            vec![(RAW, 1)],
            vec![(MID, 1)],
            PROCESSOR_CYCLE_TICKS,
        )) // 1 = B
        .connect_factories(0, 0, 1, 0) // A.RAW → B
        .connect_factories(1, 0, 0, 0) // B.MID → A
        .build();

    // Terminates (no hang) and attributes each edge its 1/5 flow, well under the
    // 1/tick belts → no belt error.
    let errors = validate_compilation_eligibility(&segment, &registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "a balanced material cycle on adequate belts must not produce a belt error, got: {:?}",
        errors
    );
}

/// review follow-up: one query's cycle cut must not leak into another
/// query's demand (cross-query memo poisoning).
///
/// Routers R and R2 both feed storage S; S feeds back into R; R also feeds
/// the real consumer F. The first pass-1 query (P1's edge into R) evaluates
/// S's demand while R is an active cycle cut — S's value on that path is 0
/// (its only outgoing edge points back at R). A cross-query memo caches that
/// path-dependent 0, and the later P2→R2 query — which reaches S with R *not*
/// an ancestor — reads it, understating demand(R2) to 0 and assigning the
/// P2→R2 belt zero flow: a false accept the pre-max-conservative model
/// would have rejected. The demand trace is query-local, so the P2→R2 edge
/// must carry the unpoisoned `min(P2's 3/5 supply, F's 2/5 demand via
/// S→R→F) = 2/5`, rejecting the 0-capacity belt.
#[test]
fn belt_demand_trace_immune_to_cycle_cut_poisoning() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();

    let build = |slow: bool| {
        let p2_edge = if slow {
            EdgeSpec::factory_to_router_rr(1, 1).with_belt(BELT_LEN, SLOW_BELT)
        } else {
            EdgeSpec::factory_to_router_rr(1, 1)
        };
        SegmentBuilder::new()
            .with_id(SegmentId::new(0, 0))
            .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS)) // 0 = P1
            .factory(FactoryBuilder::source(RAW, 3, PROCESSOR_CYCLE_TICKS)) // 1 = P2
            .factory(FactoryBuilder::sink(vec![(RAW, 2)], PROCESSOR_CYCLE_TICKS)) // 2 = F
            .storage(1000, cfg) // 0 = S
            .edge(EdgeSpec::factory_to_router_rr(0, 0)) // P1 → R
            .edge(EdgeSpec::router_rr_to_factory(0, 2)) // R → F
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
                Endpoint::storage(0),
            )) // R → S
            .edge(EdgeSpec::to_router(
                Endpoint::storage(0),
                0,
                RouterPortKind::RoundRobin,
            )) // S → R: the back-edge that makes S's demand path-dependent
            .edge(p2_edge) // P2 → R2 (the probed belt)
            .edge(EdgeSpec::from_router(
                1,
                RouterPortKind::RoundRobin,
                Endpoint::storage(0),
            )) // R2 → S
            .build()
    };

    let starved = build(true);
    let errors = validate_compilation_eligibility(&starved, &registry).errors;
    let (required, capacity) = errors
        .iter()
        .find_map(|e| match e {
            ValidationError::BeltSpeedInsufficient {
                required, capacity, ..
            } => Some((*required, *capacity)),
            _ => None,
        })
        .unwrap_or_else(|| {
            panic!(
                "the starved P2→R2 belt must reject with BeltSpeedInsufficient \
                 (a poisoned demand memo understates it to zero flow), got: {:?}",
                errors
            )
        });
    // The unpoisoned demand through S→R→F is F's 2/5; P2 supplies 3/5, so the
    // edge carries exactly min(3/5, 2/5) = 2/5 (both can_satisfy directions).
    let unpoisoned = ThroughputRate::new(2, PROCESSOR_CYCLE_TICKS as u64);
    assert!(
        required.can_satisfy(&unpoisoned) && unpoisoned.can_satisfy(&required),
        "P2→R2 must carry the unpoisoned demand (2/5), got required {:?}",
        required
    );
    assert_eq!(capacity.items, 0, "the probed belt is 0-capacity");

    // Adequate belts → no belt error (the same topology is belt-feasible).
    let adequate = build(false);
    let errors = validate_compilation_eligibility(&adequate, &registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::BeltSpeedInsufficient { .. })),
        "adequate belts must not produce a belt error, got: {:?}",
        errors
    );
}

const OVERFLOW_ITEM_A: ItemType = 30;
const OVERFLOW_ITEM_B: ItemType = 31;

/// two synchronized sources push distinct item types into one shared
/// storage slot. Each type passes a per-item output check, so the pre-fix code
/// let the pair through to the apply pass and overflowed there; the strengthened
/// 3a admission pre-check (`Storage::can_accept_all`) now catches the aggregate
/// overflow **before apply**, so the tick aborts and runs interpreted from a
/// clean state (`ExitOutputBlocked`, never the apply-pass `StorageOverflow`). A
/// compiled twin and an always-interpreted twin conserve total inventory
/// exactly. (LIFO/FIFO fill-order and filtered-slot contention are unit-tested
/// directly on `Storage::can_accept_all` in `logistics::storage` — the builder
/// cannot inject storage mode/filters through `build()`.)
#[test]
fn shared_slot_overflow_aborts_before_apply_and_conserves() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let config = StackSizeConfig::default();

    let build = |id: SegmentId| {
        SegmentBuilder::new()
            .with_id(id)
            .factory(FactoryBuilder::source(
                OVERFLOW_ITEM_A,
                1,
                PROCESSOR_CYCLE_TICKS,
            ))
            .factory(FactoryBuilder::source(
                OVERFLOW_ITEM_B,
                1,
                PROCESSOR_CYCLE_TICKS,
            ))
            // Single shared slot: the two item types contend for it.
            .storage(1, cfg)
            .connect_factory_to_storage(0, 0)
            .connect_factory_to_storage(1, 0)
            .build()
    };

    let mut compiled = build(SegmentId::new(0, 0));
    let mut interpreted = build(SegmentId::new(1, 0));

    // Prime both identically to a mid-cycle steady state, then compile one.
    tick_unpowered(&mut compiled, &config, &registry, 2);
    tick_unpowered(&mut interpreted, &config, &registry, 2);
    assert!(
        compiled
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
        "two sources to distinct item types in one storage should compile: {:?}",
        compiled.can_compile(&registry)
    );

    // Run both in lockstep until the joint completion trips the pre-check.
    for _ in 0..(PROCESSOR_CYCLE_TICKS as usize + 3) {
        if !compiled.is_compiled() {
            break;
        }
        compiled.prepare_sync_bitmaps();
        compiled.run(&[], &config, &registry);
        interpreted.prepare_sync_bitmaps();
        interpreted.run(&[], &config, &registry);
    }

    assert!(
        !compiled.is_compiled(),
        "shared-slot overflow must decompile"
    );
    // The decompile is a *plan-pass* `ExitOutputBlocked` (abort before apply),
    // NOT the apply-pass `StorageOverflow` — 3a caught the shared-slot overflow
    // before any push, so the lossy backstop arm was never reached.
    let events = compiled.decompile_events();
    assert!(
        events
            .iter()
            .any(|r| matches!(r, DecompileReason::ExitOutputBlocked { .. })),
        "must abort before apply via ExitOutputBlocked, got: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|r| matches!(r, DecompileReason::StorageOverflow { .. })),
        "must NOT reach the apply-pass StorageOverflow arm, got: {events:?}"
    );
    // Zero items lost: total inventory matches the always-interpreted twin.
    assert_eq!(
        full_inventory(&compiled),
        full_inventory(&interpreted),
        "net inventory must be conserved across the abort-to-interpreted boundary"
    );
}

/// compounding case: the frozen output buffer that would catch an
/// apply-pass overflow is itself full (bounded stack limit + pre-seeded to the
/// limit), so the pre-fix apply path drops the remainder — the exact release
/// silent-loss names. Post-fix the strengthened 3a pre-check aborts before
/// apply, so the buffer-landing arm is never reached. (Under the neuter, apply
/// runs and the full buffer forces a nonzero leftover — the `debug_assert`
/// fires; see the report's neuter check.)
#[test]
fn shared_slot_overflow_never_reaches_buffer_landing_arm() {
    use factory_core::logistics::Stack;
    use factory_core::production::FactoryBufferPort;

    const BUFFER_LIMIT: u16 = 4;

    // A bounded stack limit so the frozen output buffer can actually fill.
    let mut registry = SlotLimitConfigRegistry::new();
    let bounded = registry.add(SlotLimitConfig::new(BUFFER_LIMIT));
    let config = StackSizeConfig::default();

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(
            OVERFLOW_ITEM_A,
            1,
            PROCESSOR_CYCLE_TICKS,
        ))
        .factory(
            FactoryBuilder::source(OVERFLOW_ITEM_B, 1, PROCESSOR_CYCLE_TICKS)
                .with_slot_limit_config(bounded),
        )
        .storage(1, bounded) // single shared slot
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_registry(&registry);

    // Prime to a mid-cycle steady state.
    tick_unpowered(&mut segment, &config, &registry, 2);

    // Fill factory 1's output buffer to the stack limit, so an apply-pass
    // remainder would have nowhere to land (the compounding half of).
    {
        let mut m = segment.begin_mutation();
        m.factory_buffer_push(
            FactoryId::new(1),
            FactoryBufferPort::Output(0),
            Stack::new(OVERFLOW_ITEM_B, BUFFER_LIMIT),
        );
        m.commit(&registry).expect("buffer stage commits");
    }

    assert!(
        segment
            .compile(
                &registry,
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
        "should compile with a full output buffer: {:?}",
        segment.can_compile(&registry)
    );

    for _ in 0..(PROCESSOR_CYCLE_TICKS as usize + 3) {
        if !segment.is_compiled() {
            break;
        }
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
    }

    assert!(
        !segment.is_compiled(),
        "shared-slot overflow must decompile"
    );
    let events = segment.decompile_events();
    assert!(
        events
            .iter()
            .any(|r| matches!(r, DecompileReason::ExitOutputBlocked { .. })),
        "must abort before apply (never reaching the full-buffer landing arm), got: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|r| matches!(r, DecompileReason::StorageOverflow { .. })),
        "must NOT reach the apply-pass buffer-landing arm, got: {events:?}"
    );
}

/// Readiness / research / cross-segment rejects.
#[test]
fn compile_rejects_unprimed_executed_factory() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    // Fresh (un-primed) source at remaining==0 → executed-not-steady-state.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();
    let errors = validate_compilation_eligibility(&segment, &registry).errors;
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::ExecutedFactoryNotSteadyState {
                emission_pending: false,
                ..
            }
        )),
        "un-primed executed factory (remaining==0) must reject, got: {:?}",
        errors
    );
}

/// Power-online clause: a power-consuming
/// intermediate that is idle-but-startable (inputs staged in its buffer,
/// never started) is OFFLINE, so compiling would freeze its demand OUT of the
/// network accumulators for the whole compiled window — reject with
/// `FactoryOffline`. Bidirectional: once priming starts it (online,
/// mid-cycle), the same segment compiles.
#[test]
fn compile_rejects_offline_startable_consumer_intermediate() {
    use factory_core::logistics::Stack;
    use factory_core::production::FactoryBufferPort;
    use factory_core::world::mutation::SegmentMutationBatch;

    let s = &mut make_test_setup();
    // A real generator on the node: the consumer must actually progress
    // during the accept-half priming (satisfaction is recomputed from the
    // passed network, so a generator-less network would pin it mid-cycle).
    let generator = s
        .universe
        .world_mut(s.world)
        .unwrap()
        .add_passive_generator(400);
    s.universe
        .world_mut(s.world)
        .unwrap()
        .attach_passive_generator(generator, s.power_node)
        .unwrap();
    let seg_id = SegmentId::new(0, 0);
    let segment = SegmentBuilder::new()
        .with_id(seg_id)
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
        .factory(
            FactoryBuilder::processor(vec![(RAW, 1)], vec![(MID, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(s.power_node, 100),
        )
        .factory(FactoryBuilder::processor(
            vec![(MID, 1)],
            vec![(PRODUCT, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, s.cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factory_to_storage(2, 0)
        .build_for_world(&s.universe, s.world);
    s.universe.insert_segment(s.world, seg_id, segment).unwrap();

    // Stage inputs into the consumer's buffer WITHOUT ticking: idle
    // (remaining == 0) + startable (inputs present) + offline (never cycled).
    // The pre-review validator accepted exactly this state.
    let consumer = FactoryId::new(1);
    let mut stage = SegmentMutationBatch::new();
    stage.factory_buffer_push(consumer, FactoryBufferPort::Input(0), Stack::new(RAW, 2));
    // Also stage the exit: a 1:1:1 same-cycle chain has zero slack, so with
    // belt latency the exit idles between arrivals at every inter-tick
    // observation point. A standing buffered item keeps it back-to-back
    // (strictly mid-cycle) once primed, making the accept half reachable.
    stage.factory_buffer_push(
        FactoryId::new(2),
        FactoryBufferPort::Input(0),
        Stack::new(MID, 2),
    );
    s.universe
        .commit_segment_batch(seg_id, stage)
        .expect("segment exists")
        .expect("buffer stage commits");

    let arc = s.universe.segment(seg_id).unwrap();
    let mut seg = arc.lock().unwrap();
    let errors = validate_compilation_eligibility(&seg, &s.registry).errors;
    assert!(
        errors.iter().any(
            |e| matches!(e, ValidationError::FactoryOffline { factory } if *factory == consumer)
        ),
        "offline-but-startable consumer intermediate must reject with FactoryOffline, got: {errors:?}"
    );

    // Prime: the consumer starts and cycles on the powered network -> the
    // offline rejection clears. This is the bidirectional complement of the
    // reject half: the clause keys on online state, not on being a consumer.
    // (Full-compile acceptance of a powered segment is covered by
    // `power_topology_split_decompiles`; this staged chain phase-locks its
    // executed exit into per-cycle idle windows, so it is deliberately not
    // used as a full-eligibility subject.)
    prime_for_compile(&mut seg, &s.universe, s.network, &s.registry, 40);
    let errors = validate_compilation_eligibility(&seg, &s.registry).errors;
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::FactoryOffline { .. })),
        "an online mid-cycle consumer must not trip the power-online clause, got: {errors:?}"
    );
    // Vacuity guard: the exoneration above only means something if the
    // consumer is genuinely in the online regime (mid-cycle implies online).
    assert!(
        seg.factory_arrays().remaining_ticks_in_cycle(consumer) > 0,
        "priming should leave the powered consumer mid-cycle"
    );
}

#[test]
fn compile_rejects_emission_pending_executed_factory() {
    // A *limited* slot config (stack limit 1) so the factory output buffer +
    // belt + storage actually saturate — an unlimited config would absorb the
    // output forever and the source would never stall. An unpowered source
    // (whose cycle is gated by output space) pushes to a 1-slot storage
    // prefilled with a different item: after a couple cycles it completes but
    // cannot emit, latching emission_pending.
    use factory_core::logistics::{SlotLimitConfig, Stack};
    use factory_core::world::mutation::{
        BuilderBeltEndpointRef, BuilderPendingEdgeSpec, StorageSpec,
    };

    let mut registry = SlotLimitConfigRegistry::new();
    let cfg = registry.add(SlotLimitConfig::new(1));
    let config = StackSizeConfig::default();

    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS).with_slot_limit_config(cfg),
        )
        .build();
    {
        let mut mutation = segment.begin_mutation();
        let storage_id =
            mutation.add_storage(StorageSpec::with_contents(1, cfg, vec![Stack::new(BAR, 1)]));
        let _belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::factory(FactoryId::new(0), 0),
            to: BuilderBeltEndpointRef::pending_storage(storage_id),
            belt_length: 128,
            belt_speed: 128,
        });
        mutation.commit(&registry).expect("commit failed");
    }
    // Run well past a full cycle so the blocked emission latches emission_pending.
    tick_unpowered(
        &mut segment,
        &config,
        &registry,
        (PROCESSOR_CYCLE_TICKS as usize) * 6,
    );

    let errors = segment
        .can_compile(&registry)
        .expect_err("blocked-emission source must not compile");
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::ExecutedFactoryNotSteadyState {
                emission_pending: true,
                ..
            }
        )),
        "a source with a latched pending emission must reject, got: {:?}",
        errors
    );
}

#[test]
fn compile_rejects_research_intermediate() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let research = factory_types::ResearchTypeId(0);
    // source → procMid(RAW→MID, research) → exit(MID→FIN)→storage.
    // procMid is a frozen intermediate carrying research → reject.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
        .factory(
            FactoryBuilder::processor(vec![(RAW, 1)], vec![(MID, 1)], PROCESSOR_CYCLE_TICKS)
                .with_research(research, 5),
        )
        .factory(FactoryBuilder::processor(
            vec![(MID, 1)],
            vec![(FIN, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage(1000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factory_to_storage(2, 0)
        .build();
    let errors = validate_compilation_eligibility(&segment, &registry).errors;
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::ResearchIntermediateInCompiledSegment { .. }
        )),
        "a frozen intermediate with research contributions must reject, got: {:?}",
        errors
    );
}

#[test]
fn compile_rejects_dangling_cross_segment_belt() {
    let mut s = make_test_setup();
    use factory_core::world::mutation::{BuilderBeltEndpointRef, BuilderPendingEdgeSpec};

    // Source whose output belt dangles (no local sink) — a cross-segment seam
    // or dead end compiled mode cannot model.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS))
        .build();
    s.universe
        .insert_segment(s.world, SegmentId::new(0, 0), segment)
        .unwrap();
    let segment_arc = s.universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();
    {
        let mut mutation = segment.begin_mutation();
        let _belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::factory(FactoryId::new(0), 0),
            to: BuilderBeltEndpointRef::Dangling,
            belt_length: 128,
            belt_speed: 128,
        });
        mutation.commit(&s.registry).expect("commit failed");
    }
    let errors = segment
        .can_compile(&s.registry)
        .expect_err("dangling belt must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::CrossSegmentFlowInCompiledSegment { .. })),
        "a dangling (half-connected) belt must reject, got: {:?}",
        errors
    );
}

/// Power-topology decompile: splitting the compiled segment's power
/// network decompiles it, via the power-wire apply hook (which bypasses the
/// coarse `commit_inner` mutation hook).
#[test]
fn power_topology_split_decompiles() {
    use super::super::common::run_checked;
    use factory_core::logistics::SlotLimitConfig;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two nodes joined into one network; a generator on node_a powers both.
    let node_a = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let node_b = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(400);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(generator, node_a)
        .unwrap();

    // Two consumer-sources (one per node) pushing to their own storages.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(RAW, 1, PROCESSOR_CYCLE_TICKS).with_power_consumer(node_a, 100),
        )
        .factory(
            FactoryBuilder::source(MID, 1, PROCESSOR_CYCLE_TICKS).with_power_consumer(node_b, 100),
        )
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Prime to steady state, then compile (both factories mid-cycle, one network).
    run_checked(&mut universe, segment_id, 30);
    {
        let arc = universe.segment(segment_id).unwrap();
        let mut seg = arc.lock().unwrap();
        assert!(
            seg.compile(
                universe.slot_limit_registry(),
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok(),
            "single-network balanced segment should compile: {:?}",
            seg.can_compile(universe.slot_limit_registry())
        );
        assert!(seg.is_compiled());
    }

    // Split the power network. The world-tier power op re-keys the compiled
    // segment's factories without touching `commit_inner`, so only the F12 hook
    // can decompile it.
    universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    let arc = universe.segment(segment_id).unwrap();
    let seg = arc.lock().unwrap();
    assert!(
        !seg.is_compiled(),
        "a power-network split must decompile the compiled segment"
    );
}

// =============================================================================
// lifecycle-plumbing tests: T6.
//
// Decompile-hook narrowing, the depletion horizon, and the per-tick
// decompile-event observability surface. Compiled mode is
// still test-only (no wire op until P3), so these drive segments directly.
// =============================================================================

/// Builds a `storage0(RAW) → proc0(RAW→FIN) → storage1` pure converter. `proc0`
/// touches storage on both sides so it is a storage-touching executed factory
/// with exactly one `ExternalInput` (storage0) — the compiled segment thus
/// carries a finite depletion horizon. `raw` seeds storage0's reservoir.
fn build_converter_segment(
    id: SegmentId,
    cfg: factory_types::SlotLimitConfigId,
    raw: u16,
) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(id)
        .factory(FactoryBuilder::processor(
            vec![(RAW, 1)],
            vec![(FIN, 1)],
            PROCESSOR_CYCLE_TICKS,
        ))
        .storage_with_items(cfg, RAW, raw)
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(0, 1)
        .build()
}

/// An exempt-only `StoragePull` batch leaves a compiled segment compiled
/// AND moves its depletion horizon earlier; a following exempt
/// `StoragePushStacks` deposit pushes the horizon back out.
#[test]
fn exempt_batch_leaves_compiled_and_moves_horizon() {
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::SegmentMutationBatch;
    use factory_types::StorageId;

    let mut s = make_test_setup();
    let seg_id = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg_id, build_converter_segment(seg_id, s.cfg, 200))
        .unwrap();

    // Prime proc0 to mid-cycle, then compile and record the horizon.
    let h0 = {
        let arc = s.universe.segment(seg_id).unwrap();
        let mut seg = arc.lock().unwrap();
        tick_unpowered(&mut seg, &s.config, &s.registry, 17);
        seg.compile(
            &s.registry,
            factory_core::world::CompileTrigger::UserRequested,
        )
        .unwrap_or_else(|e| panic!("pure converter should compile: {e:?}"));
        assert!(seg.is_compiled());
        seg.compiled_depletion_horizon()
            .expect("an external input yields a finite horizon")
    };

    // Exempt-only batch: pull RAW out of storage0. Must stay compiled,
    // and the reservoir shrinks → the horizon moves EARLIER.
    let mut pull = SegmentMutationBatch::new();
    pull.storage_pull(StorageId::new(0), 1, 20);
    s.universe
        .commit_segment_batch(seg_id, pull)
        .expect("segment exists")
        .expect("exempt pull commits");
    let h1 = {
        let arc = s.universe.segment(seg_id).unwrap();
        let seg = arc.lock().unwrap();
        assert!(
            seg.is_compiled(),
            "an exempt-only StoragePull batch must NOT decompile"
        );
        seg.compiled_depletion_horizon().expect("still finite")
    };
    assert!(
        h1 < h0,
        "withdrawing from the input reservoir must move the horizon earlier: {h1} < {h0}"
    );

    // Exempt deposit: push RAW back into storage0 → horizon moves LATER.
    let mut deposit = SegmentMutationBatch::new();
    deposit.storage_push_stacks(StorageId::new(0), vec![Stack::new(RAW, 40)]);
    s.universe
        .commit_segment_batch(seg_id, deposit)
        .expect("segment exists")
        .expect("exempt deposit commits");
    let h2 = {
        let arc = s.universe.segment(seg_id).unwrap();
        let seg = arc.lock().unwrap();
        assert!(
            seg.is_compiled(),
            "an exempt-only deposit must NOT decompile"
        );
        seg.compiled_depletion_horizon().expect("still finite")
    };
    assert!(
        h2 > h1,
        "depositing into the input reservoir must push the horizon out: {h2} > {h1}"
    );
}

/// A mixed batch (one exempt op + one non-exempt structural op)
/// decompiles the whole segment (membership check), and the reason is
/// surfaced on the per-tick decompile-event log; `take_decompile_events`
/// drains it.
#[test]
fn mixed_batch_decompiles_and_logs_reason() {
    use factory_core::world::mutation::{SegmentMutationBatch, StorageSpec};
    use factory_types::StorageId;

    let mut s = make_test_setup();
    let seg_id = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg_id, build_converter_segment(seg_id, s.cfg, 200))
        .unwrap();
    {
        let arc = s.universe.segment(seg_id).unwrap();
        let mut seg = arc.lock().unwrap();
        tick_unpowered(&mut seg, &s.config, &s.registry, 17);
        seg.compile(
            &s.registry,
            factory_core::world::CompileTrigger::UserRequested,
        )
        .unwrap();
        assert!(seg.is_compiled());
    }

    // Mixed batch: an exempt pull PLUS a non-exempt add_storage. The single
    // non-exempt op decompiles the whole batch.
    let mut mixed = SegmentMutationBatch::new();
    mixed.storage_pull(StorageId::new(0), 1, 5);
    mixed.add_storage(StorageSpec::new(100, s.cfg));
    s.universe
        .commit_segment_batch(seg_id, mixed)
        .expect("segment exists")
        .expect("mixed batch commits");

    let arc = s.universe.segment(seg_id).unwrap();
    let mut seg = arc.lock().unwrap();
    assert!(
        !seg.is_compiled(),
        "a batch with any non-exempt op must decompile (membership check)"
    );
    assert_eq!(
        seg.decompile_events(),
        &[DecompileReason::TopologyChanged],
        "the decompile reason is surfaced on the per-tick observability log"
    );
    assert_eq!(
        seg.compiled_depletion_horizon(),
        None,
        "the horizon is None once interpreted"
    );
    // The consumer drains via `take`; a second read is empty.
    let drained = seg.take_decompile_events();
    assert_eq!(drained, vec![DecompileReason::TopologyChanged]);
    assert!(
        seg.decompile_events().is_empty(),
        "take_decompile_events drains the log"
    );
}

/// Reaching the depletion horizon forces the authoritative re-evaluate:
/// the source input runs dry, `run_compiled`'s per-tick pre-check decompiles
/// with `SourceInputDepleted`, and the horizon had predicted that exact tick.
/// (the horizon is a scheduling projection; the pre-check is the
/// authoritative conservation backstop.)
#[test]
fn horizon_reached_forces_source_input_depleted() {
    let mut s = make_test_setup();
    let seg_id = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg_id, build_converter_segment(seg_id, s.cfg, 12))
        .unwrap();
    let arc = s.universe.segment(seg_id).unwrap();
    let mut seg = arc.lock().unwrap();
    tick_unpowered(&mut seg, &s.config, &s.registry, 12);
    seg.compile(
        &s.registry,
        factory_core::world::CompileTrigger::UserRequested,
    )
    .unwrap();
    assert!(seg.is_compiled());

    // Tick one at a time to depletion, remembering the horizon that was
    // projected on the last still-compiled tick.
    let mut last_horizon = seg.compiled_depletion_horizon();
    let mut depleted_at = None;
    for _ in 0..200 {
        if !seg.is_compiled() {
            break;
        }
        last_horizon = seg.compiled_depletion_horizon();
        tick_unpowered(&mut seg, &s.config, &s.registry, 1);
        if !seg.is_compiled() {
            depleted_at = Some(seg.current_tick());
            break;
        }
    }

    let depleted_at = depleted_at.expect("the compiled segment must deplete and decompile");
    assert!(
        seg.decompile_events()
            .iter()
            .any(|e| matches!(e, DecompileReason::SourceInputDepleted { .. })),
        "depletion must decompile with SourceInputDepleted, got {:?}",
        seg.decompile_events()
    );
    assert_eq!(
        last_horizon,
        Some(depleted_at),
        "the depletion horizon predicted the exact tick the input ran dry"
    );
}

/// the commit-path compile/decompile ops + the `can_compile` facade.
/// Un-primed: `Universe::segment_can_compile` reports ineligible and a committed
/// `CompileSegment` fails per-op with `MutationError::CompileRejected` (the
/// compact R2 mirror). Primed: both report eligible and the op compiles; a
/// `DecompileSegment` op reverts it.
#[test]
fn compile_op_commit_path_rejects_ineligible_and_succeeds_primed() {
    use super::super::common::{run_checked, with_segment};
    use factory_core::logistics::SlotLimitConfig;
    use factory_core::world::CompileRejectionKind;
    use factory_core::world::mutation::{MutationError, SegmentMutationBatch};

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Unpowered source → roomy storage: compile-eligible once primed mid-cycle.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg = universe.add_segment(world, segment).unwrap();

    // Un-primed: the facade reports ineligible and a committed compile op
    // fails per-op with a compact `CompileRejected` (executed source sits at
    // remaining==0). The segment stays interpreted.
    let preview = universe
        .segment_can_compile(seg)
        .expect("segment is in the universe");
    let errors = preview.expect_err("an un-primed source is not compile-eligible");
    assert!(!errors.is_empty());
    {
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        let failures = universe
            .commit_segment_batch(seg, batch)
            .expect("segment is in the universe")
            .expect_err("un-primed compile must fail");
        match failures.expect_direct() {
            MutationError::CompileRejected { first, error_count } => {
                assert!(*error_count >= 1);
                // The compact mirror's first kind must equal the first
                // full-validator error kind the facade returned (the R2
                // mapping is faithful).
                assert_eq!(*first, errors[0].rejection_kind());
                assert_eq!(*first, CompileRejectionKind::ExecutedFactoryNotSteadyState);
            }
            other => panic!("expected CompileRejected, got {other:?}"),
        }
    }
    assert!(!with_segment(&universe, seg, |s| s.is_compiled()));

    // Prime to mid-cycle: both the facade and a committed compile op succeed.
    run_checked(&mut universe, seg, 8);
    assert!(
        universe.segment_can_compile(seg).unwrap().is_ok(),
        "a primed source → storage segment is compile-eligible"
    );
    {
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe
            .commit_segment_batch(seg, batch)
            .unwrap()
            .expect("primed compile must succeed");
    }
    assert!(with_segment(&universe, seg, |s| s.is_compiled()));

    // A committed decompile op reverts to interpreted.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.decompile_segment();
        universe
            .commit_segment_batch(seg, batch)
            .unwrap()
            .expect("decompile op never fails");
    }
    assert!(!with_segment(&universe, seg, |s| s.is_compiled()));
}

/// the compile op applies STRICTLY LAST in its batch, after the
/// coarse decompile hook and every mutation. On an already-compiled segment, a
/// `[AddStorage, CompileSegment]` batch must end **compiled** with a
/// `TopologyChanged` decompile logged: the coarse hook decompiles (before the
/// batch applies), the add applies, then the trailing compile recompiles
/// against post-add topology. Were the compile applied anywhere but last, the
/// coarse hook would fire *after* it and leave the segment decompiled — the
/// opposite end-state — so "compiled + TopologyChanged logged" uniquely proves
/// the mutate-then-recompile ordering (the accepted cosmetic quirk).
#[test]
fn compile_op_applies_last_after_the_coarse_decompile_hook() {
    use super::super::common::{run_checked, with_segment};
    use factory_core::logistics::SlotLimitConfig;
    use factory_core::world::StorageSpec;
    use factory_core::world::mutation::SegmentMutationBatch;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg = universe.add_segment(world, segment).unwrap();
    run_checked(&mut universe, seg, 8);

    // Compile it first.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.compile_segment(false);
        universe.commit_segment_batch(seg, batch).unwrap().unwrap();
    }
    assert!(with_segment(&universe, seg, |s| s.is_compiled()));

    // Mutate + recompile in one batch against the already-compiled segment.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_storage(StorageSpec::new(500, cfg));
        batch.compile_segment(false);
        universe.commit_segment_batch(seg, batch).unwrap().unwrap();
    }
    with_segment(&universe, seg, |s| {
        assert!(
            s.is_compiled(),
            "the trailing compile ran last and recompiled against post-add topology"
        );
        assert!(
            s.decompile_events()
                .iter()
                .any(|e| matches!(e, DecompileReason::TopologyChanged)),
            "the coarse hook decompiled (TopologyChanged) before the trailing recompile, got {:?}",
            s.decompile_events()
        );
    });
}

// ============================================================================
// Fluid compilation eligibility
// ============================================================================
//
// v1 admits *intermediate* fluid factories on rate-sustainable, fully-satisfied,
// adequately-buffered networks and rejects *executed* fluid factories. Most
// eligibility fixtures below lean on the D4 refinement: a "pure-fluid converter"
// — a factory with fluid I/O but no item recipe — is an isolated graph node that
// classifies intermediate, so a single converter + its fluid network is the
// minimal intermediate-fluid segment (no item chain, no power). These validate
// the validator's reading of static config/network state; they do not exercise
// runtime consumption (an item-recipe-free factory never wakes — a pre-existing
// wake gap, out of scope). The D2 counter-freeze test uses a real,
// item-driven consumer chain (the realistic boiler case). Every reject test has
// an exoneration twin (a paired accept), per the non-vacuous-test discipline.

const WATER: FluidType = 70;
const STEAM: FluidType = 71;
const CONV_TPC: u16 = 5;

/// A minimal universe for fluid-compilation tests: one world with a healthy
/// power network (a passive generator makes the tick's power phase well-formed)
/// even though the fluid converters below are power-free intermediates.
fn fluid_universe() -> (Universe, WorldId, PowerNodeRef, SlotLimitConfigId) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(generator, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    (universe, world, power_node, cfg)
}

/// A factory with a fluid input and *nothing else* — no item I/O, no fluid
/// output. Such a factory never cycles at runtime (nothing drives its cycle),
/// so its config demand is fictional and the eligibility law counts it as
/// ZERO effective drain. Kept only for the tests that pin exactly that
/// rejection (and the detached-port test, where cycling is irrelevant).
fn inert_fluid_sink(fluid: FluidType, vpc: u16, capacity: u16) -> FactoryBuilder {
    FactoryBuilder::processor(vec![], vec![], CONV_TPC).with_fluid_input(fluid, vpc, capacity)
}

/// Appends a *cycling* fluid consumer to `builder`: an item-driven
/// intermediate (`item_base` → `item_base + 1`, plus the fluid input) fed by
/// an item source and drained by an item sink, so the declared fluid demand
/// is real at runtime — the shape the effective-demand law requires of a
/// compile-eligible fluid consumer. Appends three factories starting at
/// `first_idx` (which the caller must supply as the number of factories
/// already added); the fluid-consuming intermediate is `first_idx + 1`.
fn cycling_fluid_consumer(
    builder: SegmentBuilder,
    first_idx: usize,
    fluid: FluidType,
    vpc: u16,
    capacity: u16,
    tpc: u16,
    item_base: ItemType,
) -> SegmentBuilder {
    builder
        .factory(FactoryBuilder::source(item_base, 1, tpc))
        .factory(
            FactoryBuilder::processor(vec![(item_base, 1)], vec![(item_base + 1, 1)], tpc)
                .with_fluid_input(fluid, vpc, capacity),
        )
        .factory(FactoryBuilder::sink(vec![(item_base + 1, 1)], tpc))
        .connect_factories(first_idx, 0, first_idx + 1, 0)
        .connect_factories(first_idx + 1, 0, first_idx + 2, 0)
}

/// A power-free factory that produces `vpc` mB of `fluid` per `CONV_TPC`-tick
/// cycle from nothing and has no item I/O — a pure-fluid converter.
fn fluid_producer(fluid: FluidType, vpc: u16, capacity: u16) -> FactoryBuilder {
    FactoryBuilder::processor(vec![], vec![], CONV_TPC).with_fluid_output(fluid, vpc, capacity)
}

/// Ticks the whole universe `n` times (interpreted), priming fluid networks.
fn prime(universe: &mut Universe, n: usize) {
    for _ in 0..n {
        tick_core(universe);
    }
}

/// Locks segment `seg` and runs the compile-eligibility validator, returning
/// `(is_eligible, errors)`.
fn eligibility(universe: &Universe, seg: SegmentId) -> (bool, Vec<ValidationError>) {
    let seg_arc = universe.segment(seg).unwrap();
    let guard = seg_arc.lock().unwrap();
    let result = validate_compilation_eligibility(&guard, universe.slot_limit_registry());
    (result.is_eligible, result.errors)
}

// --- Accepts ---------------------------------------------------------------

/// `P == 0 ∧ S == C` with a *cycling* consumer: an item-driven fluid
/// intermediate funded by a passive source at exactly its demand compiles,
/// and the fluid-consuming mid classifies *intermediate*, not executed.
/// Exoneration twin of `compiled_fluid_inert_sink_fictional_demand_rejects`.
#[test]
fn compiled_fluid_source_funded_converter_compiles_and_is_intermediate() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    // 100 mB WATER / 5 ticks = 20 mB/tick demand, drawn by a cycling chain.
    let seg = cycling_fluid_consumer(SegmentBuilder::new(), 0, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S == C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, net)
        .unwrap();

    prime(&mut universe, 40);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        eligible,
        "source-funded cycling fluid consumer should compile: {errors:?}"
    );

    let seg_arc = universe.segment(seg_id).unwrap();
    let mut guard = seg_arc.lock().unwrap();
    assert!(
        guard
            .compile(
                universe.slot_limit_registry(),
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    let state = guard.compiled_state().unwrap();
    assert!(
        state.is_intermediate(FactoryId::new(1)),
        "the fluid-consuming mid must classify intermediate, not executed"
    );
}

/// regression: an *inert* fluid sink (fluid input, no item I/O, no fluid
/// output) never cycles, so its config demand is fictional — a network whose
/// config *looks* balanced (`S == config C`) has real net inflow and must
/// reject. This exact fixture compiled before the effective-demand law (it
/// was the pre-accept fixture) while its interpreted pool filled at
/// +20 mB/tick against a frozen compiled pool.
#[test]
fn compiled_fluid_inert_sink_fictional_demand_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let seg = SegmentBuilder::new()
        .factory(inert_fluid_sink(WATER, 100, 5000)) // config C = 20 mB/tick, effective 0
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S == config C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();

    prime(&mut universe, 40);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        !eligible,
        "inert-sink fictional demand must not compile (S=20 vs effective C=0)"
    );
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced for fictional demand, got: {errors:?}"
    );
}

/// regression (activity gate): a passive source filling a tank with no
/// consumers at all — no fluid factory anywhere — is net inflow and must
/// reject: interpreted fills the pool to capacity while compiled freezes it.
/// Pre-the law only ran when `P > 0` or `config C > 0`, so this shape
/// compiled. The segment carries a minimal item chain so the reject is
/// attributable to the fluid law, not an empty-segment artifact.
#[test]
fn compiled_fluid_source_only_pool_fill_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(FOO, 1, CONV_TPC))
        .factory(FactoryBuilder::sink(vec![(FOO, 1)], CONV_TPC))
        .connect_factories(0, 0, 1, 0)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S > 0, C = 0
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();

    prime(&mut universe, 10);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        !eligible,
        "source-only pool-fill network must not compile (S=20 vs C=0)"
    );
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced for source-only inflow, got: {errors:?}"
    );
}

/// `P == 0 ∧ S > C`: passive-source surplus is NOT freeze-sound and must reject.
/// `update_pool` fills the pool from the surplus source until it clamps at
/// capacity, while compiled mode freezes `pool_level` — so an `S > C` network
/// diverges without bound (interpreted fills to cap; compiled stays frozen). An
/// empirical probe on this exact shape measured a >13k mB compiled-vs-interpreted
/// pool gap and climbing; the `P == 0` law is `S == C`, matching the `P > 0`
/// `S + P == C` rule.
#[test]
fn compiled_fluid_source_surplus_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let seg = cycling_fluid_consumer(SegmentBuilder::new(), 0, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (cycling)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 30).unwrap(); // S > C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, net)
        .unwrap();

    prime(&mut universe, 40);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "source surplus (S > C) must reject");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced for S > C, got: {errors:?}"
    );
}

/// `P == C` factory-producer loop with adequate pool capacity compiles. Two
/// pure-fluid converters (a producer and a consumer at equal rates) on one
/// network, tank present.
#[test]
fn compiled_fluid_producer_loop_balanced_compiles() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new().factory(fluid_producer(WATER, 100, 5000)); // P = 20 mB/tick
    let seg = cycling_fluid_consumer(builder, 1, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (cycling, fid 2)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();

    prime(&mut universe, 60);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        eligible,
        "balanced producer loop with a tank should compile: {errors:?}"
    );

    // D4: the pure-fluid *producer* (fluid output, no item I/O) still
    // classifies intermediate — an isolated graph node kept out of the
    // executed set. (The pure-fluid *consumer* variant is now rejected as
    // inert, so this is D4's remaining live consumer-side coverage.)
    let seg_arc = universe.segment(seg_id).unwrap();
    let mut guard = seg_arc.lock().unwrap();
    assert!(
        guard
            .compile(
                universe.slot_limit_registry(),
                factory_core::world::CompileTrigger::UserRequested
            )
            .is_ok()
    );
    let state = guard.compiled_state().unwrap();
    assert!(
        state.is_intermediate(FactoryId::new(0)),
        "pure-fluid producer must classify intermediate (D4), not executed"
    );
}

/// Two independent balanced fluid networks in one segment compile — fluid
/// balance is per-network (no analog of `MultipleNetworksInCompiledSegment`).
#[test]
fn compiled_fluid_multi_network_independent_compiles() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = cycling_fluid_consumer(SegmentBuilder::new(), 0, WATER, 100, 5000, CONV_TPC, 90);
    let seg = cycling_fluid_consumer(builder, 3, STEAM, 100, 5000, CONV_TPC, 92)
        .build_for_world(&universe, world); // fluid mids at fids 1 and 4
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net_a, 10_000).unwrap();
    universe.add_fluid_to_pool(net_a, 5_000).unwrap();
    let src_a = universe.add_passive_fluid_source(seg_id, 20).unwrap();
    universe
        .attach_passive_fluid_source(seg_id, src_a, node_a.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, net_a)
        .unwrap();

    let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net_b, 10_000).unwrap();
    universe.add_fluid_to_pool(net_b, 5_000).unwrap();
    let src_b = universe.add_passive_fluid_source(seg_id, 20).unwrap();
    universe
        .attach_passive_fluid_source(seg_id, src_b, node_b.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(4)), 0, net_b)
        .unwrap();

    prime(&mut universe, 40);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        eligible,
        "two independent balanced fluid networks should compile: {errors:?}"
    );
}

/// The law uses **exact rationals**, so an exactly-balanced network with awkward
/// cycle times compiles even though a ceiled `fluid_rate_per_tick`
/// implementation would read it as a deficit and reject.
///
/// Three consumers at 1 mB / 3 ticks = exact 1/3 each → C = 1 mB/tick. One
/// producer at 1 mB / 1 tick → P = 1 mB/tick. Exact `S + P == C` (0 + 1 == 1).
/// Ceiled: each consumer `ceil(1·1024/3) = 342` → cons sum 1026 > prod 1024, a
/// false deficit.
#[test]
fn compiled_fluid_ceil_adverse_exact_balance_compiles() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new()
        .factory(FactoryBuilder::processor(vec![], vec![], 1).with_fluid_output(WATER, 1, 5000));
    let builder = cycling_fluid_consumer(builder, 1, WATER, 1, 5000, 3, 90);
    let builder = cycling_fluid_consumer(builder, 4, WATER, 1, 5000, 3, 92);
    let seg =
        cycling_fluid_consumer(builder, 7, WATER, 1, 5000, 3, 94).build_for_world(&universe, world); // fluid mids at fids 2, 5, 8
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    for fid in [2, 5, 8] {
        universe
            .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(fid)), 0, net)
            .unwrap();
    }

    prime(&mut universe, 60);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        eligible,
        "exact-rational balance (3×1/3 == 1) should compile — a ceiled impl \
         would falsely reject: {errors:?}"
    );
}

// --- Rejects (each with an exoneration twin above) -------------------------

/// `P == 0 ∧ S < C`: passive source cannot sustain the consumer → the network is
/// unbalanced (deficit). Twin: `compiled_fluid_source_funded_converter_*`.
#[test]
fn compiled_fluid_source_deficit_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let seg = cycling_fluid_consumer(SegmentBuilder::new(), 0, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (cycling)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 10).unwrap(); // S < C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, net)
        .unwrap();

    prime(&mut universe, 20);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "source deficit must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced, got: {errors:?}"
    );
}

/// `P > C` (producer surplus): net inflow backs up into producer buffers →
/// output-block/stall. Rejects. Twin: `compiled_fluid_producer_loop_balanced_*`.
#[test]
fn compiled_fluid_producer_surplus_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new().factory(fluid_producer(WATER, 120, 5000)); // P = 24 mB/tick
    let seg = cycling_fluid_consumer(builder, 1, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (cycling, fid 2)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    universe.add_fluid_to_pool(net, 5_000).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();

    prime(&mut universe, 30);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "producer surplus must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced, got: {errors:?}"
    );
}

/// `P < C` with no source (`S + P < C`): deficit brownouts the consumer.
/// Rejects. Twin: `compiled_fluid_producer_loop_balanced_*`.
#[test]
fn compiled_fluid_producer_deficit_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new().factory(fluid_producer(WATER, 80, 5000)); // P = 16 mB/tick
    let seg = cycling_fluid_consumer(builder, 1, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (cycling, fid 2)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();

    prime(&mut universe, 30);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "producer deficit must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "expected FluidNetworkUnbalanced, got: {errors:?}"
    );
}

/// A producer-fed (`P > 0`) network whose **stored** pool capacity is below one
/// tick of total inflow rejects on the pool-capacity floor even though the rates
/// balance.
///
/// The floor validates the *stored* `pool_capacity` — the value the runtime
/// deposit / delivery-counter path actually consumes — not a recomputed `Σvpc`.
/// Attaching a producer/source auto-provisions capacity (a producer's own output
/// buffer is its one-cycle tank; a source contributes its rate — fluid_api.rs),
/// so the stored value normally meets the floor. But it can drift below: an
/// in-place recipe `vpc`-grow does not restamp the port's capacity contribution
/// (the substrate-staleness class filed as). Here we force the stored value
/// below the floor directly with `remove_tank_capacity`, keeping the coverage
/// substrate-bug-independent — the point is that the floor rejects a network
/// whose stored buffering cannot carry its inflow. Twin:
/// `compiled_fluid_producer_loop_balanced_compiles` (adequately buffered).
#[test]
fn compiled_fluid_undersized_producer_network_rejects_on_capacity_floor() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new().factory(fluid_producer(WATER, 100, 5000)); // P = 20 mB/tick, +100 stored cap
    let seg = cycling_fluid_consumer(builder, 1, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (balanced, cycling, fid 2)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();
    // The producer port provisioned 100 mB of stored capacity; strip it to 10,
    // below the floor `ceil(S + P) = ceil(20) = 20`.
    universe.remove_tank_capacity(net, 90).unwrap();

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(
        !eligible,
        "under-capacity producer network must not compile"
    );
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidPoolCapacityInsufficient { .. })),
        "expected FluidPoolCapacityInsufficient, got: {errors:?}"
    );
    // NOT rejected as unbalanced — the rates DO balance (P == C); the capacity
    // floor is the operative check.
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "the fixture is rate-balanced; the capacity floor should fire, not unbalanced: {errors:?}"
    );
}

/// A live fluid buffer row not attached to any network rejects. Twin:
/// `compiled_fluid_source_funded_converter_*` (attached).
#[test]
fn compiled_fluid_detached_port_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    // The inert sink is fine here: detachment is checked per live row,
    // independent of effective demand.
    let seg = SegmentBuilder::new()
        .factory(inert_fluid_sink(WATER, 100, 5000))
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();
    // Deliberately do NOT attach the fluid input to any network.

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "detached fluid port must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidPortDetached { .. })),
        "expected FluidPortDetached, got: {errors:?}"
    );
}

/// A balanced producer loop that is not yet at full satisfaction at the compile
/// instant (the producer has not warmed up / the pool is empty) rejects on the
/// readiness satisfaction check — even though the rates balance. The exoneration
/// twin is `compiled_fluid_producer_loop_balanced_compiles` (same fixture,
/// primed + pre-filled to steady state).
#[test]
fn compiled_fluid_unsatisfied_at_compile_rejects() {
    let (mut universe, world, _pn, _cfg) = fluid_universe();
    let builder = SegmentBuilder::new().factory(fluid_producer(WATER, 100, 5000)); // P = 20 mB/tick
    let seg = cycling_fluid_consumer(builder, 1, WATER, 100, 5000, CONV_TPC, 90)
        .build_for_world(&universe, world); // C = 20 mB/tick (balanced, cycling, fid 2)
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 10_000).unwrap();
    // No pre-fill: the pool starts empty and the producer's first cycle has
    // not completed within the 3-tick prime, so satisfaction stays 0.
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();

    prime(&mut universe, 3);

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "under-satisfied network must not compile");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnsatisfied { .. })),
        "expected FluidNetworkUnsatisfied, got: {errors:?}"
    );
    assert!(
        !errors
            .iter()
            .any(|e| matches!(e, ValidationError::FluidNetworkUnbalanced { .. })),
        "the fixture is rate-balanced; only the satisfaction check should fire: {errors:?}"
    );
}

/// D1 (generator arm): an *executed* factory with fluid I/O rejects. Here a
/// mid-chain power **producer** (generator) — executed via the generator term,
/// not the source/dest/storage terms — carries a fluid input. The storage-touch
/// arm is covered by `world::fluid::compiled_mode_rejects_fluid_factories`.
#[test]
fn compiled_fluid_executed_generator_rejects() {
    let (mut universe, world, power_node, _cfg) = fluid_universe();
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(FOO, 1, PROCESSOR_CYCLE_TICKS))
        .factory(
            // Mid-chain (belt in + belt out) so it is NOT a graph source/dest,
            // yet a power producer → executed via the generator term. Fluid
            // input makes it executed-with-fluid → D1 reject.
            FactoryBuilder::processor(vec![(FOO, 1)], vec![(BAR, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_producer(power_node, GENERATOR_POWER_OUTPUT)
                .with_fluid_input(WATER, 100, 5000),
        )
        .factory(FactoryBuilder::sink(vec![(BAR, 1)], PROCESSOR_CYCLE_TICKS))
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (eligible, errors) = eligibility(&universe, seg_id);
    assert!(!eligible, "executed generator with fluid must not compile");
    assert!(
        errors.iter().any(|e| matches!(
            e,
            ValidationError::FluidExecutedFactoriesInCompiledSegment { .. }
        )),
        "expected FluidExecutedFactoriesInCompiledSegment (generator arm), got: {errors:?}"
    );
}

// --- D2: delivery-counter freeze (two-sided) -------------------------------

/// The lazily-committed fluid delivery counter must be rebased across a compiled
/// freeze window. Uses a realistic item-driven boiler chain so the
/// intermediate actively consumes WATER.
///
/// The load-bearing oracle is the **exact counter equality** at decompile:
/// `fluid_network.fluid_delivered(now) == counter_at_compile`. It is genuinely
/// two-sided — verified to fail under BOTH neuters. Under a *no-rebase* impl the
/// counter folds in the whole frozen window (`+ satisfaction × window`) → too
/// *high* (phantom catch-up); under a *commit-nothing* rebase the un-committed
/// pre-compile span is dropped → too *low* (strands below the consumer cursor,
/// swallowing owed fill / breaking conservation).
///
/// A raw-buffer-level "resume" observation is deliberately NOT the discriminator:
/// the going-offline `sync_consumer_delivery` re-syncs a starved consumer's
/// cursor down to the stranded counter, self-healing a visible multi-tick stall,
/// so the level would resume even under the broken rebase. The counter value,
/// which that resync cannot repair, is the reliable signal.
#[test]
fn compiled_fluid_delivery_counter_rebased_across_freeze() {
    const ITEM_IN: ItemType = 72;
    const ITEM_OUT: ItemType = 73;

    let (mut universe, world, _pn, _cfg) = fluid_universe();
    // A realistic boiler-style chain: source → intermediate (item in, WATER in,
    // item out) → sink. The intermediate is item-driven, so it actively cycles
    // and drains its WATER consumer buffer — exercising the delivery counter.
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_IN, 1, CONV_TPC))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_IN, 1)], vec![(ITEM_OUT, 1)], CONV_TPC)
                .with_fluid_input(WATER, 100, 5000), // C = 20 mB/tick
        )
        .factory(FactoryBuilder::sink(vec![(ITEM_OUT, 1)], CONV_TPC))
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let mid = FactoryRef::new(seg_id, FactoryId::new(1));
    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    let net_id = net.local;
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S == C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe.attach_fluid_input_to_network(mid, 0, net).unwrap();

    let cid = {
        let seg_arc = universe.segment(seg_id).unwrap();
        let g = seg_arc.lock().unwrap();
        g.factory_arrays().fluid_consumer_ids(mid.local)[0]
    };

    // Prime a LONG steady-state run so the counter's commit point lags far
    // behind the live tick — this is exactly the pre-compile span a
    // commit-nothing rebase would destroy.
    prime(&mut universe, 100);

    // Tick until a compilable (mid-cycle) instant, recording the compile-instant
    // counter and frozen observed level at the tick we actually compile.
    let (compile_tick, counter_at_compile, frozen_level) = loop {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut g = seg_arc.lock().unwrap();
        let ct = g.current_tick();
        let counter = g.fluid_network(net_id).unwrap().fluid_delivered(ct);
        let level = g.flushed_consumer_level(cid);
        if g.compile(
            universe.slot_limit_registry(),
            factory_core::world::CompileTrigger::UserRequested,
        )
        .is_ok()
        {
            break (ct, counter, level);
        }
        drop(g);
        tick_core(&mut universe);
    };

    // Run the freeze window. The observed level must be static throughout.
    for _ in 0..25 {
        tick_core(&mut universe);
        let seg_arc = universe.segment(seg_id).unwrap();
        let g = seg_arc.lock().unwrap();
        assert!(g.is_compiled(), "must stay compiled through the window");
        assert_eq!(
            g.flushed_consumer_level(cid),
            frozen_level,
            "observed consumer level must be frozen while compiled"
        );
    }

    // Decompile. The two-sided oracle: the counter carries NO window-span
    // contribution (fails 'no rebase') AND is not stranded below its
    // compile-instant value (fails 'commit-nothing').
    let now = {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut g = seg_arc.lock().unwrap();
        g.decompile(DecompileReason::UserRequested);
        let now = g.current_tick();
        assert_eq!(
            g.fluid_network(net_id).unwrap().fluid_delivered(now),
            counter_at_compile,
            "post-decompile counter must equal its compile-instant value: the frozen \
             window ({} ticks) delivered nothing, and the un-committed pre-compile span \
             must have been committed first",
            now - compile_tick
        );
        now
    };
    assert!(now > compile_tick, "the freeze window must be non-empty");

    // Liveness: interpreted execution resumes cleanly (the segment keeps
    // stepping without decompile-loop / stall panics).
    for _ in 0..10 {
        tick_core(&mut universe);
    }
    let seg_arc = universe.segment(seg_id).unwrap();
    let g = seg_arc.lock().unwrap();
    assert!(
        !g.is_compiled(),
        "segment stays interpreted after decompile"
    );
}

// --- Conservation twins ------------------------------------------
//
// The load-bearing oracle: an item chain whose frozen intermediate is
// fluid-coupled produces byte-identical NET ITEM INVENTORY whether run
// compiled or interpreted, across the compile → run → decompile → resume
// lifecycle — the fluid analog of `deep_chain_conservation_with_frozen_
// intermediates`. Two topologies exercise both fluid-balance regimes: a
// source-funded WATER consumer (`P == 0, S == C`) and a factory-producer WATER
// loop (`P == C`, no source). Both run an interpreted control segment beside
// the compiled one in the same universe, so identical priming is structural.

/// Total item count across every storage in `seg`.
fn segment_storage_total(universe: &Universe, seg: SegmentId) -> u32 {
    let arc = universe.segment(seg).unwrap();
    let g = arc.lock().unwrap();
    g.storages().iter().map(|st| st.total_item_count()).sum()
}

/// Builds a boiler-style chain into `universe`:
/// `source(ITEM_IN) → mid(item in, WATER in, item out) → exit(item→FIN) →
/// storage`, with a passive-WATER-source-funded network at `S == C`. `mid`
/// (factory 1) is a fluid-coupled frozen intermediate; source (0) + exit (2)
/// are executed. Returns the segment id.
fn build_fluid_boiler(
    universe: &mut Universe,
    world: WorldId,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    const ITEM_IN: ItemType = 80;
    const ITEM_MID: ItemType = 81;
    const ITEM_FIN: ItemType = 82;

    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_IN, 1, CONV_TPC))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_IN, 1)], vec![(ITEM_MID, 1)], CONV_TPC)
                .with_fluid_input(WATER, 100, 5000), // C = 20 mB/tick
        )
        .factory(FactoryBuilder::processor(
            vec![(ITEM_MID, 1)],
            vec![(ITEM_FIN, 1)],
            CONV_TPC,
        ))
        .storage(100_000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factory_to_storage(2, 0)
        .build_for_world(universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let mid = FactoryRef::new(seg_id, FactoryId::new(1));
    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S == C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe.attach_fluid_input_to_network(mid, 0, net).unwrap();
    seg_id
}

/// Builds a producer-loop chain into `universe`:
/// `source(ITEM_A) → prod(item in, WATER out) → cons(item in, WATER in) →
/// exit(item→OUT) → storage`, with prod + cons on ONE WATER network at
/// `P == C` and no passive source. `prod` (1) + `cons` (2) are fluid-coupled
/// frozen intermediates; source (0) + exit (3) are executed. Returns the id.
fn build_fluid_producer_loop(
    universe: &mut Universe,
    world: WorldId,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    const ITEM_A: ItemType = 83;
    const ITEM_MID: ItemType = 84;
    const ITEM_FIN: ItemType = 85;
    const ITEM_OUT: ItemType = 86;

    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, CONV_TPC))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_MID, 1)], CONV_TPC)
                .with_fluid_output(WATER, 100, 5000), // P = 20 mB/tick
        )
        .factory(
            FactoryBuilder::processor(vec![(ITEM_MID, 1)], vec![(ITEM_FIN, 1)], CONV_TPC)
                .with_fluid_input(WATER, 100, 5000), // C = 20 mB/tick
        )
        .factory(FactoryBuilder::processor(
            vec![(ITEM_FIN, 1)],
            vec![(ITEM_OUT, 1)],
            CONV_TPC,
        ))
        .storage(100_000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factories(2, 0, 3, 0)
        .connect_factory_to_storage(3, 0)
        .build_for_world(universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 25_000).unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(2)), 0, net)
        .unwrap();
    seg_id
}

/// Locks `seg`, ticks the universe until the segment compiles (mid-cycle
/// instant), and returns the tick at compile. Panics if it never compiles.
fn tick_until_compiled(universe: &mut Universe, seg: SegmentId) {
    for _ in 0..CONV_TPC as usize + 1 {
        {
            let arc = universe.segment(seg).unwrap();
            let mut g = arc.lock().unwrap();
            if g.compile(
                universe.slot_limit_registry(),
                factory_core::world::CompileTrigger::UserRequested,
            )
            .is_ok()
            {
                return;
            }
        }
        tick_core(universe);
    }
    panic!("segment {seg:?} never reached a compilable instant");
}

/// Twin 1 — source-funded WATER consumer (`P == 0, S == C`).
#[test]
fn compiled_fluid_boiler_conservation() {
    let (mut universe, world, _pn, cfg) = fluid_universe();
    let seg_a = build_fluid_boiler(&mut universe, world, cfg); // interpreted control
    let seg_b = build_fluid_boiler(&mut universe, world, cfg); // compiled

    // Prime both to steady state (chains filled + cycling, networks satisfied).
    prime(&mut universe, 60);

    // Resolve B's fluid handles for the frozen-state assertions.
    let (net_b, cid_b) = {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        let cid = g.factory_arrays().fluid_consumer_ids(FactoryId::new(1))[0];
        let net = g.fluid_buffers().consumer_network_id(cid).unwrap();
        (net, cid)
    };

    // Compile B at a compilable instant; A stays interpreted throughout.
    tick_until_compiled(&mut universe, seg_b);
    {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        let state = g.compiled_state().unwrap();
        assert!(
            state.is_intermediate(FactoryId::new(1)),
            "the WATER-coupled stage must be a frozen intermediate"
        );
        assert!(
            state.is_executed(FactoryId::new(0)) && state.is_executed(FactoryId::new(2)),
            "source + storage-exit are executed"
        );
    }

    // Capture B's frozen fluid state.
    let (frozen_pool, frozen_consumer) = {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        (
            g.fluid_network(net_b).unwrap().pool_level(),
            g.flushed_consumer_level(cid_b),
        )
    };

    // Compiled window: B's fluid pool + consumer buffer stay frozen.
    for _ in 0..30 {
        tick_core(&mut universe);
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        assert!(g.is_compiled(), "B must stay compiled through the window");
        assert_eq!(
            g.fluid_network(net_b).unwrap().pool_level(),
            frozen_pool,
            "compiled pool must stay frozen"
        );
        assert_eq!(
            g.flushed_consumer_level(cid_b),
            frozen_consumer,
            "compiled consumer level must stay frozen"
        );
    }

    // Decompile B; resume interpreted on both.
    {
        let arc = universe.segment(seg_b).unwrap();
        let mut g = arc.lock().unwrap();
        g.decompile(DecompileReason::UserRequested);
    }
    for _ in 0..30 {
        tick_core(&mut universe);
    }

    // Conservation: net item inventory matches across the compile/decompile
    // boundary. A is the always-interpreted control.
    let inv_a = segment_storage_total(&universe, seg_a);
    let inv_b = segment_storage_total(&universe, seg_b);
    assert!(
        inv_a > 0,
        "the chain must have produced ITEM_FIN into storage"
    );
    assert_eq!(
        inv_a, inv_b,
        "net storage inventory must match compiled-vs-interpreted (source-funded twin)"
    );
}

/// Twin 2 — factory-producer WATER loop (`P == C`, no source).
#[test]
fn compiled_fluid_producer_loop_conservation() {
    let (mut universe, world, _pn, cfg) = fluid_universe();
    let seg_a = build_fluid_producer_loop(&mut universe, world, cfg); // interpreted
    let seg_b = build_fluid_producer_loop(&mut universe, world, cfg); // compiled

    prime(&mut universe, 60);

    let net_b = {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        let cid = g.factory_arrays().fluid_consumer_ids(FactoryId::new(2))[0];
        g.fluid_buffers().consumer_network_id(cid).unwrap()
    };

    tick_until_compiled(&mut universe, seg_b);
    {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        let state = g.compiled_state().unwrap();
        assert!(
            state.is_intermediate(FactoryId::new(1)) && state.is_intermediate(FactoryId::new(2)),
            "the WATER producer + consumer must both be frozen intermediates"
        );
        assert!(
            state.is_executed(FactoryId::new(0)) && state.is_executed(FactoryId::new(3)),
            "source + storage-exit are executed"
        );
    }

    // B's WATER pool is frozen while compiled (no fluid moves).
    let frozen_pool = {
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        g.fluid_network(net_b).unwrap().pool_level()
    };
    for _ in 0..30 {
        tick_core(&mut universe);
        let arc = universe.segment(seg_b).unwrap();
        let g = arc.lock().unwrap();
        assert!(g.is_compiled());
        assert_eq!(
            g.fluid_network(net_b).unwrap().pool_level(),
            frozen_pool,
            "compiled WATER pool must stay frozen"
        );
    }

    {
        let arc = universe.segment(seg_b).unwrap();
        let mut g = arc.lock().unwrap();
        g.decompile(DecompileReason::UserRequested);
    }
    for _ in 0..30 {
        tick_core(&mut universe);
    }

    let inv_a = segment_storage_total(&universe, seg_a);
    let inv_b = segment_storage_total(&universe, seg_b);
    assert!(
        inv_a > 0,
        "the loop chain must have produced ITEM_OUT into storage"
    );
    assert_eq!(
        inv_a, inv_b,
        "net storage inventory must match compiled-vs-interpreted (producer-loop twin)"
    );
}

// =============================================================================
// Priority-router compile eligibility (the five-rule contract).
//
// Naming: PR_* item types; `pr_*` helpers. Each rejection shape is
// constructed so exactly ONE of the five priority rules fires (readiness errors
// coexist for un-primed shapes — they are orthogonal to the priority rules and
// do not mask a priority-rule neuter). The compile-success / parity / D4 tests
// prime clean shapes that fully compile.
// =============================================================================

use factory_core::world::CompileRejectionKind;

const PR_X: ItemType = 11; // routed item
const PR_Y: ItemType = 12; // one consumer output
const PR_Z: ItemType = 13; // another consumer output

/// Registry whose config 0 is a realistic finite slot limit (back-pressuring).
fn pr_finite_reg() -> SlotLimitConfigRegistry {
    let mut r = SlotLimitConfigRegistry::new();
    r.add(SlotLimitConfig::new(64));
    r
}
const PR_C0: SlotLimitConfigId = SlotLimitConfigId(0);

fn pr_is_priority_kind(k: CompileRejectionKind) -> bool {
    matches!(
        k,
        CompileRejectionKind::PriorityOutputSinkStarvation
            | CompileRejectionKind::PriorityOutputUnbackpressured
    )
}

/// Assert `expected` is the UNIQUE priority-rule error among `errs` (present,
/// and no other priority rule fires). Readiness/balance errors are ignored.
fn pr_assert_unique_priority_error(errs: &[ValidationError], expected: CompileRejectionKind) {
    let priority: Vec<CompileRejectionKind> = errs
        .iter()
        .map(|e| e.rejection_kind())
        .filter(|k| pr_is_priority_kind(*k))
        .collect();
    assert!(
        priority.contains(&expected),
        "expected {expected:?} among priority errors, got {priority:?} (all: {errs:?})"
    );
    assert!(
        priority.iter().all(|k| *k == expected),
        "no sibling priority rule may fire (per-rule uniqueness); got {priority:?}"
    );
}

/// Assert NO priority-rule error is present (a shape the priority rules admit).
fn pr_assert_no_priority_error(errs: &[ValidationError]) {
    let priority: Vec<CompileRejectionKind> = errs
        .iter()
        .map(|e| e.rejection_kind())
        .filter(|k| pr_is_priority_kind(*k))
        .collect();
    assert!(
        priority.is_empty(),
        "expected no priority error, got {priority:?}"
    );
}

// ---- per-rule-unique rejection shapes -----------------------------------

/// Sink-steal (unique): producer 0.5/t → R{ pri→storage, rr→C(0.5/t) }. The storage is a
/// non-back-pressuring sink and C is a demanded sibling ⇒ sink starvation, and
/// nothing else fires (rr branch ≤ cap; factory-free priority target ⇒ unbackpressured/contention
/// N/A).
#[test]
fn priority_r1_sink_starvation_is_unique() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            2,
        ))
        .storage(10_000, PR_C0)
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::storage(0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 1)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_unique_priority_error(&errs, CompileRejectionKind::PriorityOutputSinkStarvation);
}

/// Sink starvation applies to output edges of EVERY port kind on a
/// priority-bearing router: a router made priority-bearing by its INPUT, with a
/// round-robin output to a storage beside a demanded round-robin consumer
/// branch, must reject — the interpreted split routes half the flow into the
/// non-back-pressuring storage (the consumer sustains ~half nominal) while the
/// flow model attributes the storage branch zero, so compiled would certify
/// nominal. Round-robin-ONLY routers keep the modeled baseline (the flow-model
/// storage-share gap, tracked separately) — see the sibling test below.
#[test]
fn priority_bearing_rr_storage_sibling_rejects_sink_starvation() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            2,
        ))
        .storage(10_000, PR_C0)
        .storage(10_000, PR_C0)
        // Priority INPUT is the only priority port — both outputs are
        // round-robin. Pre-widening this shape passed every priority rule.
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 1)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_unique_priority_error(&errs, CompileRejectionKind::PriorityOutputSinkStarvation);
}

/// The round-robin-only twin of the test above (zero priority ports) raises NO
/// priority-rule error: round-robin routers with storage fan-out keep today's
/// modeled baseline — the storage-share attribution gap is a flow-model issue
/// scoped to round-robin routers, not a priority-eligibility concern.
#[test]
fn rr_only_router_storage_sibling_raises_no_priority_error() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            2,
        ))
        .storage(10_000, PR_C0)
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 1)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    let priority_kinds = [
        CompileRejectionKind::PriorityOutputSinkStarvation,
        CompileRejectionKind::PriorityOutputUnbackpressured,
    ];
    assert!(
        errs.iter()
            .all(|e| !priority_kinds.contains(&e.rejection_kind())),
        "round-robin-only storage fan-out must not trip a priority rule: {errs:?}"
    );
}

/// Unbackpressured (unique): clean splitter under an UNLIMITED registry, both branch demands ≤
/// cap. The priority target's buffer is unlimited (no back-pressure) with a
/// demanded sibling ⇒ unbackpressured.
#[test]
fn priority_r2_unbackpressured_is_unique() {
    let (reg, _) = SlotLimitConfigRegistry::with_unlimited();
    let seg = pr_unlimited_splitter(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_unique_priority_error(&errs, CompileRejectionKind::PriorityOutputUnbackpressured);
}

/// Per-item resolution: a registry whose DEFAULT is finite but whose flowing
/// item is overridden to unlimited must still reject (checking only the default
/// would false-accept the override).
#[test]
fn priority_r2_per_item_override_max_rejects() {
    let mut reg = SlotLimitConfigRegistry::new();
    let mut c = SlotLimitConfig::new(64);
    c.set_for_item(PR_X, u16::MAX); // the flowing item is unlimited
    reg.add(c);
    let seg = pr_unlimited_splitter(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_unique_priority_error(&errs, CompileRejectionKind::PriorityOutputUnbackpressured);
}

/// Narrowness: default unlimited but the FLOWING item overridden finite ⇒
/// back-pressured ⇒ the priority rules admit it (per-item resolution, not the
/// default, is what the check reads).
#[test]
fn priority_r2_per_item_override_finite_is_admitted() {
    let mut reg = SlotLimitConfigRegistry::new();
    let mut c = SlotLimitConfig::new(u16::MAX);
    c.set_for_item(PR_X, 64); // the flowing item is back-pressured
    reg.add(c);
    let seg = pr_unlimited_splitter(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_no_priority_error(&errs);
}

/// Narrowness: a single priority output with NO demanded sibling does not
/// reject (there is nothing for the priority branch to starve).
#[test]
fn priority_r2_no_demanded_sibling_is_admitted() {
    let (reg, _) = SlotLimitConfigRegistry::with_unlimited();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            2,
        ))
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_no_priority_error(&errs);
}

/// Full-rate single branch is now ADMITTED (the retired wake-cap rule
/// `PriorityBranchThroughputExceeded` used to reject this): a single priority
/// output carrying 1/t. The router post-route self-wake lifted the single-branch
/// throughput cap, so interpreted sustains full duty and matches compiled — no
/// priority rule fires (no sibling ⇒ starvation N/A). Belt capacity is still
/// bounded per edge by the demand-attributed belt-flow check.
#[test]
fn priority_full_rate_single_branch_is_admitted() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 1))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            1,
        ))
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_no_priority_error(&errs);
}

/// Full-rate pri-in → rr-out passthrough is now ADMITTED (the retired
/// `PriorityBranchThroughputExceeded` used to reject it via the priority-INPUT
/// trigger): a router made priority-bearing by its input, carrying 1/t through a
/// round-robin output. With the wake cap retired the branch sustains full duty
/// interpreted, so no priority rule fires.
#[test]
fn priority_full_rate_priority_input_passthrough_is_admitted() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 1))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            1,
        ))
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_no_priority_error(&errs);
}

/// Priority-target convergence is now ADMITTED (the retired
/// `PriorityTargetContended` rule used to reject it): consumer-form convergence.
/// P1 → R{ pri→C2, rr→sibling }; P2 → C2 directly, so a second internal supplier
/// converges on the priority target C2. The self-wake keeps the priority branch
/// at full duty, so the win/spill oscillation no longer degrades sustained
/// throughput below the flow model — no priority rule fires (finite buffers ⇒
/// unbackpressured N/A; factory target ⇒ sink-steal N/A).
#[test]
fn priority_target_convergence_is_admitted() {
    let reg = pr_finite_reg();
    let seg = pr_convergence_shape(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    pr_assert_no_priority_error(&errs);
}

/// Narrowness for the sink-steal: a priority→storage with NO demanded sibling is not a
/// starvation steal — it rejects on IMBALANCE (the unconsumed priority→storage
/// flow is surplus), NOT `PriorityOutputSinkStarvation`.
#[test]
fn priority_r1_no_sibling_rejects_imbalance_not_starvation() {
    let reg = pr_finite_reg();
    let seg = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::storage(0),
        ))
        .build_with_registry(&reg);
    let errs = validate_compilation_eligibility(&seg, &reg).errors;
    assert!(
        errs.iter()
            .any(|e| matches!(e, ValidationError::ProductionSurplus { .. })),
        "unconsumed priority→storage flow is a surplus, got: {errs:?}"
    );
    pr_assert_no_priority_error(&errs);
}

/// Clean splitter shared by the unbackpressured tests: producer 0.5/t → R{ pri→C1(0.25),
/// rr→C2(0.25) }. Whether the unbackpressured check fires depends on `reg`'s slot limits.
fn pr_unlimited_splitter(reg: &SlotLimitConfigRegistry) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            4,
        ))
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Z, 1)],
            4,
        ))
        .storage(10_000, PR_C0)
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .connect_factory_to_storage(2, 1)
        .build_with_registry(reg)
}

/// Convergence shape: two suppliers on the priority target C2.
fn pr_convergence_shape(reg: &SlotLimitConfigRegistry) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2)) // f0 P1 0.5/t
        .factory(FactoryBuilder::source(PR_X, 1, 4)) // f1 P2 0.25/t
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Z, 1)],
            2,
        )) // f2 C2 0.5/t
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            4,
        )) // f3 sibling 0.25/t
        .storage(10_000, PR_C0)
        .storage(10_000, PR_C0)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(2, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(3, 0),
        ))
        .edge(EdgeSpec::new(
            Endpoint::factory(1),
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(2, 0)
        .connect_factory_to_storage(3, 1)
        .build_with_registry(reg)
}

// ---- parity + gate removal + config-raise decompile -------------------------------

use super::super::common::{run_checked, with_segment};
use factory_core::utils::builders::RouterPortSlot;
use factory_core::world::mutation::SegmentMutationBatch;

/// The cycle-5-aligned clean priority splitter (a common mid-cycle phase
/// exists): producer 0.4/t (2 PR_X / 5t) → R{ (pri|rr)→C1(0.2/t), rr→C2(0.2/t) },
/// finite buffers. Both branch demands ≤ cap, no convergence, back-pressured ⇒
/// the priority rules admit it.
fn pr_clean_splitter(
    reg: &SlotLimitConfigRegistry,
    c: SlotLimitConfigId,
    pri: bool,
) -> factory_core::world::Segment {
    let k1 = if pri {
        RouterPortKind::Priority
    } else {
        RouterPortKind::RoundRobin
    };
    SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 2)) // 0.5/t, one item per cycle (smooth)
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            4,
        )) // 0.25/t
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Z, 1)],
            4,
        )) // 0.25/t
        .storage(10_000, c)
        .storage(10_000, c)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(0, k1, Endpoint::factory_port(1, 0)))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .connect_factory_to_storage(2, 1)
        .build_with_registry(reg)
}

fn pr_total_inventory(seg: &factory_core::world::Segment) -> u32 {
    seg.storages().iter().map(|st| st.total_item_count()).sum()
}

/// Parity for the admitted class. Over a steady window (no compile
/// boundary inside it, so belt-residency transients cancel), the compiled
/// priority splitter delivers the same storage delta as its interpreted twin
/// AND its all-RR twin: compiled runs the executed factories at nominal, and in
/// the admitted envelope the interpreted priority splitter delivers that same
/// nominal rate — the equivalence compiled mode certifies. Its all-RR twin
/// confirms priority behaves like round-robin here.
#[test]
fn priority_splitter_parity_compiled_interpreted_rr() {
    let reg = pr_finite_reg();
    let cfg = StackSizeConfig::default();
    let mut compiled = pr_clean_splitter(&reg, PR_C0, true);
    let mut interpreted = pr_clean_splitter(&reg, PR_C0, true);
    let mut rr = pr_clean_splitter(&reg, PR_C0, false);

    let step = |s: &mut factory_core::world::Segment, n: usize| {
        for _ in 0..n {
            s.prepare_sync_bitmaps();
            s.run(&[], &cfg, &reg);
        }
    };

    // Prime the compiled twin until compilable; prime the others the same #ticks.
    let mut primed = 0usize;
    for _ in 0..300 {
        if compiled.can_compile(&reg).is_ok() {
            break;
        }
        step(&mut compiled, 1);
        primed += 1;
    }
    assert!(
        compiled.can_compile(&reg).is_ok(),
        "clean splitter must reach a compilable phase"
    );
    step(&mut interpreted, primed);
    step(&mut rr, primed);
    assert!(
        compiled
            .compile(&reg, factory_core::world::CompileTrigger::UserRequested)
            .is_ok()
    );

    // Warm all three well past the compile boundary AND past the interpreted
    // priority twin's buffer-fill transient (its priority target fills to the
    // slot limit before steady state — the equivalence claim is steady-state).
    // Then measure a window entirely within steady state (a multiple of the
    // cycle, no phase straddle). The compiled twin runs COMPILED throughout.
    const WINDOW: usize = 500;
    for s in [&mut compiled, &mut interpreted, &mut rr] {
        step(s, 900);
    }
    let start = (
        pr_total_inventory(&compiled),
        pr_total_inventory(&interpreted),
        pr_total_inventory(&rr),
    );
    for s in [&mut compiled, &mut interpreted, &mut rr] {
        step(s, WINDOW);
    }
    assert!(
        compiled.is_compiled(),
        "compiled twin runs compiled across the window"
    );
    let dc = pr_total_inventory(&compiled) as i64 - start.0 as i64;
    let di = pr_total_inventory(&interpreted) as i64 - start.1 as i64;
    let dr = pr_total_inventory(&rr) as i64 - start.2 as i64;
    assert!(di > 0, "the splitter must produce");
    // 0.5/t nominal over the window; equal deltas within a tick of phase slack.
    let tol = (WINDOW as i64) / 100 + 2;
    assert!(
        (dc - di).abs() <= tol,
        "compiled delta {dc} must equal the interpreted priority twin {di} (steady state)"
    );
    assert!(
        (dc - dr).abs() <= tol,
        "compiled priority delta {dc} must equal its all-RR twin {dr}"
    );
}

/// A 1-in / 1-out priority passthrough: producer 1/t → R{ pri-in, pri-out } →
/// consumer 1/t, finite buffers. Its single branch carries ~1/t — DOUBLE the old
/// wake-handshake cap (1 item / 2 ticks) that `PriorityBranchThroughputExceeded`
/// enforced, so before the retirement this shape was rejected.
fn pr_priority_passthrough(
    reg: &SlotLimitConfigRegistry,
    c: SlotLimitConfigId,
) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PR_X, 1, 1)) // 1/t producer
        .factory(FactoryBuilder::processor(
            vec![(PR_X, 1)],
            vec![(PR_Y, 1)],
            1,
        )) // 1/t consumer
        .storage(10_000, c)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .build_with_registry(reg)
}

/// Retirement safety net: a shape the retired `PriorityBranchThroughputExceeded`
/// rule rejected (a single priority branch at ~1/t — double the old cap) is now
/// (a) compile-ELIGIBLE and (b) compiled-vs-interpreted parity-clean. The router
/// post-route self-wake keeps the interpreted router at full duty, so its
/// steady-state delivery matches the compiled twin's nominal 1/t. Neuter — remove
/// the router self-wake — and the interpreted twin falls to ~0.5/t, breaking
/// parity: this is the falsification pin for the R4 retirement.
#[test]
fn priority_passthrough_full_rate_parity_compiled_interpreted() {
    let reg = pr_finite_reg();
    let cfg = StackSizeConfig::default();
    let mut compiled = pr_priority_passthrough(&reg, PR_C0);
    let mut interpreted = pr_priority_passthrough(&reg, PR_C0);

    let step = |s: &mut factory_core::world::Segment, n: usize| {
        for _ in 0..n {
            s.prepare_sync_bitmaps();
            s.run(&[], &cfg, &reg);
        }
    };

    // Prime the compiled twin until compilable; prime interpreted the same #ticks.
    let mut primed = 0usize;
    for _ in 0..300 {
        if compiled.can_compile(&reg).is_ok() {
            break;
        }
        step(&mut compiled, 1);
        primed += 1;
    }
    // (a) compile-ELIGIBLE — the retired branch-cap rule used to reject this shape.
    assert!(
        compiled.can_compile(&reg).is_ok(),
        "full-rate priority passthrough must be compile-eligible after the R4 \
         retirement, got: {:?}",
        compiled.can_compile(&reg)
    );
    step(&mut interpreted, primed);
    assert!(
        compiled
            .compile(&reg, factory_core::world::CompileTrigger::UserRequested)
            .is_ok()
    );

    // Warm past the compile boundary AND the interpreted buffer-fill transient,
    // then measure a window entirely within steady state.
    const WINDOW: usize = 500;
    for s in [&mut compiled, &mut interpreted] {
        step(s, 900);
    }
    let start = (
        pr_total_inventory(&compiled),
        pr_total_inventory(&interpreted),
    );
    for s in [&mut compiled, &mut interpreted] {
        step(s, WINDOW);
    }
    assert!(
        compiled.is_compiled(),
        "compiled twin runs compiled across the window"
    );
    let dc = pr_total_inventory(&compiled) as i64 - start.0 as i64;
    let di = pr_total_inventory(&interpreted) as i64 - start.1 as i64;
    assert!(di > 0, "the passthrough must produce");

    // (b) parity: compiled nominal 1/t == interpreted steady-state 1/t.
    let tol = (WINDOW as i64) / 100 + 2;
    assert!(
        (dc - di).abs() <= tol,
        "compiled delta {dc} must equal the interpreted twin {di} (full-duty steady state)"
    );
    // The interpreted single branch sustains ~1/t — ABOVE the retired 1-item /
    // 2-tick cap that rejected this shape. Without the self-wake it phase-locks
    // to ~0.5/t and this bound (and the parity above) fail.
    assert!(
        di >= (WINDOW as i64) * 3 / 4,
        "interpreted single branch sustains ~1/t (double the retired cap): {di}/{WINDOW}"
    );
}

/// Builds a primed, COMPILED priority splitter in a universe. C1/C2 cite the
/// returned finite config (so raising it exercises the config-raise hook).
fn pr_compiled_priority_universe() -> (Universe, SegmentId, SlotLimitConfigId) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let finite = universe.add_slot_limit_config(SlotLimitConfig::new(64));
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PR_X, 2, 5))
        .factory(
            FactoryBuilder::processor(vec![(PR_X, 1)], vec![(PR_Y, 1)], 5)
                .with_slot_limit_config(finite),
        )
        .factory(
            FactoryBuilder::processor(vec![(PR_X, 1)], vec![(PR_Z, 1)], 5)
                .with_slot_limit_config(finite),
        )
        .storage(10_000, finite)
        .storage(10_000, finite)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .connect_factory_to_storage(2, 1)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();
    pr_prime_and_compile(&mut universe, seg_id);
    (universe, seg_id, finite)
}

/// Builds a primed, COMPILED all-round-robin twin (no priority ports) in a
/// universe; C1/C2 cite the returned finite config.
fn pr_compiled_rr_universe() -> (Universe, SegmentId, SlotLimitConfigId) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let finite = universe.add_slot_limit_config(SlotLimitConfig::new(64));
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(PR_X, 2, 5))
        .factory(
            FactoryBuilder::processor(vec![(PR_X, 1)], vec![(PR_Y, 1)], 5)
                .with_slot_limit_config(finite),
        )
        .factory(
            FactoryBuilder::processor(vec![(PR_X, 1)], vec![(PR_Z, 1)], 5)
                .with_slot_limit_config(finite),
        )
        .storage(10_000, finite)
        .storage(10_000, finite)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .connect_factory_to_storage(2, 1)
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();
    pr_prime_and_compile(&mut universe, seg_id);
    (universe, seg_id, finite)
}

fn pr_prime_and_compile(universe: &mut Universe, seg_id: SegmentId) {
    let mut ok = false;
    for _ in 0..300 {
        if universe.segment_can_compile(seg_id).unwrap().is_ok() {
            ok = true;
            break;
        }
        run_checked(universe, seg_id, 1);
    }
    assert!(ok, "universe splitter must reach a compilable phase");
    let mut batch = SegmentMutationBatch::new();
    batch.compile_segment(false);
    universe
        .commit_segment_batch(seg_id, batch)
        .unwrap()
        .expect("compile must succeed");
    assert!(with_segment(universe, seg_id, |s| s.is_compiled()));
}

/// The blanket priority-port gate is gone: a previously-rejected finite
/// priority splitter compiles end-to-end through the facade + the wire op.
#[test]
fn previously_unsupported_priority_splitter_compiles_end_to_end() {
    let (universe, seg_id, _cfg) = pr_compiled_priority_universe();
    // pr_compiled_priority_universe already asserted can_compile Ok + the
    // CompileSegment op succeeded + is_compiled; confirm the compiled state.
    assert!(with_segment(&universe, seg_id, |s| s.is_compiled()));
}

/// A raise of a config a priority output target cites decompiles the
/// compiled segment (`SlotLimitConfigRaised`), and a recompile then rejects as
/// unbackpressured (the raised config is now unlimited for the flowing item).
#[test]
fn slot_limit_raise_decompiles_priority_segment_and_blocks_recompile() {
    let (mut universe, seg_id, finite) = pr_compiled_priority_universe();
    // Raise the cited config to unlimited (the D4 anti-monotone input) and run
    // the config-raise consumer sweep (the hook lives inside it).
    universe.set_slot_limit_config(finite, SlotLimitConfig::unlimited());
    universe.wake_slot_limit_config_consumers(finite);

    assert!(
        !with_segment(&universe, seg_id, |s| s.is_compiled()),
        "the raise must decompile the priority segment"
    );
    let events = universe.drain_segment_decompile_events();
    assert!(
        events
            .iter()
            .any(|(sid, r)| *sid == seg_id && *r == DecompileReason::SlotLimitConfigRaised),
        "the decompile reason must be SlotLimitConfigRaised, got {events:?}"
    );
    // The now-unlimited config makes the priority target unbackpressured.
    let errs = universe
        .segment_can_compile(seg_id)
        .unwrap()
        .expect_err("recompile must reject after the raise");
    assert!(
        errs.iter()
            .any(|e| e.rejection_kind() == CompileRejectionKind::PriorityOutputUnbackpressured),
        "recompile must reject as unbackpressured, got {errs:?}"
    );
}

/// An all-RR compiled segment is untouched by a config raise
/// (raise-monotone-safe: no priority output, so the hook does not fire).
#[test]
fn slot_limit_raise_leaves_rr_only_segment_compiled() {
    let (mut universe, seg_id, finite) = pr_compiled_rr_universe();
    universe.set_slot_limit_config(finite, SlotLimitConfig::unlimited());
    universe.wake_slot_limit_config_consumers(finite);
    assert!(
        with_segment(&universe, seg_id, |s| s.is_compiled()),
        "an all-RR compiled segment must survive a config raise"
    );
    let events = universe.drain_segment_decompile_events();
    assert!(
        events.is_empty(),
        "no decompile event expected, got {events:?}"
    );
}

/// Invariance pin — a segment-tier config-id change (a non-exempt batch)
/// decompiles a compiled priority segment via the existing coarse hook
/// (`TopologyChanged`), independent of the config-raise hook.
#[test]
fn segment_config_id_change_decompiles_priority_segment() {
    let (mut universe, seg_id, _finite) = pr_compiled_priority_universe();
    let other = universe.add_slot_limit_config(SlotLimitConfig::new(128));
    let mut batch = SegmentMutationBatch::new();
    batch.set_storage_slot_limit_config_id(factory_types::StorageId::new(0), other);
    universe
        .commit_segment_batch(seg_id, batch)
        .unwrap()
        .expect("config-id change applies");
    assert!(
        !with_segment(&universe, seg_id, |s| s.is_compiled()),
        "a segment-tier config-id change must decompile via the coarse hook"
    );
    let events = universe.drain_segment_decompile_events();
    assert!(
        events
            .iter()
            .any(|(sid, r)| *sid == seg_id && *r == DecompileReason::TopologyChanged),
        "reason must be TopologyChanged, got {events:?}"
    );
}

/// Invariance pin — reassigning a router port to Priority on a compiled
/// all-RR segment (gaining its first priority port) decompiles it via the
/// coarse hook, so any recompile re-validates against the new port kinds.
#[test]
fn reassign_to_priority_decompiles_rr_segment() {
    let (mut universe, seg_id, _finite) = pr_compiled_rr_universe();
    // Belt 1 is R→C1 (a router output). Flip its port to Priority.
    let mut batch = SegmentMutationBatch::new();
    batch.reassign_router_port_kind(
        factory_types::RouterId::new(0),
        factory_types::BeltId::new(1),
        RouterPortSlot::append(RouterPortKind::Priority),
    );
    universe
        .commit_segment_batch(seg_id, batch)
        .unwrap()
        .expect("reassign applies");
    assert!(
        !with_segment(&universe, seg_id, |s| s.is_compiled()),
        "gaining a priority port must decompile the compiled RR segment"
    );
}

// =============================================================================
// Sticky-intent compile (deterministic auto-recompile)
// =============================================================================
//
// These drive the embedder-shaped `tick_core_sticky` loop (the sticky attempt
// gate before the wave, then the compile/decompile event drains after), so they
// exercise the same pinned pipeline position the server / client / listen host
// use. The `build_converter_segment` fixture (`storage0(RAW) → proc0 → storage1`,
// power-free) lets a test deplete storage0 to force a `SourceInputDepleted`
// decompile, then replenish to observe the sticky recompile at the next cadence.

/// Smallest tick `>= from` on segment `idx`'s stagger cadence.
fn next_cadence_tick(from: factory_types::Ticks, idx: u16) -> factory_types::Ticks {
    let target = (idx as factory_types::Ticks) % STICKY_RECOMPILE_INTERVAL_TICKS;
    let mut t = from;
    while t % STICKY_RECOMPILE_INTERVAL_TICKS != target {
        t += 1;
    }
    t
}

/// Commit a single compile-control / storage op batch on `seg`.
fn commit_batch(
    universe: &mut Universe,
    seg: SegmentId,
    build: impl FnOnce(&mut SegmentMutationBatch),
) {
    let mut batch = SegmentMutationBatch::new();
    build(&mut batch);
    universe
        .commit_segment_batch(seg, batch)
        .expect("segment exists")
        .expect("batch commits");
}

/// storage0 (the RAW external-input reservoir) item count.
fn raw_count(universe: &Universe, seg: SegmentId) -> u32 {
    with_segment(universe, seg, |s| s.storages()[0].item_count(RAW))
}

/// Prime a freshly-installed converter to a mid-cycle steady state (the compile
/// readiness rule rejects `remaining == 0`), returning the universe at a tick
/// boundary.
fn prime_converter(universe: &mut Universe, n: usize) {
    for _ in 0..n {
        tick_core_sticky(universe);
    }
}

/// Test 1 — self-heal: a sticky segment whose source input depletes decompiles,
/// and after the reservoir is replenished it recompiles **exactly** at the next
/// cadence tick, surfacing a `StickyRecompile` compile event.
#[test]
fn sticky_segment_self_heals_at_next_cadence_tick() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    // Small reservoir so it depletes quickly.
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 4))
        .unwrap();
    prime_converter(&mut s.universe, 12);

    // Arm sticky via the commit choke point (UserRequested compile + Sticky
    // intent). The UserRequested compile event drains on the first tick below.
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });
    assert!(with_segment(&s.universe, seg, |x| x.is_compiled()));
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::Sticky)
    );

    let mut saw_user_requested = false;
    let mut decompile_tick = None;
    let mut recompile_tick = None;
    let mut expected_recompile = None;
    for _ in 0..200 {
        let t = s.universe.current_tick();
        let (compiles, decompiles) = tick_core_sticky(&mut s.universe);

        for (sid, trig) in &compiles {
            if *sid == seg && *trig == CompileTrigger::UserRequested {
                saw_user_requested = true;
            }
            if *sid == seg && *trig == CompileTrigger::StickyRecompile {
                recompile_tick = Some(t);
            }
        }

        if decompile_tick.is_none()
            && decompiles.iter().any(|(sid, r)| {
                *sid == seg && matches!(r, DecompileReason::SourceInputDepleted { .. })
            })
        {
            decompile_tick = Some(t);
            // The starved factory parked with an empty reservoir.
            assert_eq!(
                raw_count(&s.universe, seg),
                0,
                "reservoir must be drained at decompile"
            );
            // Replenish generously (current_tick is now t+1); the next cadence
            // tick is where the gate should recompile.
            expected_recompile = Some(next_cadence_tick(s.universe.current_tick(), seg.index));
            commit_batch(&mut s.universe, seg, |b| {
                b.storage_push_stacks(
                    factory_types::StorageId::new(0),
                    vec![factory_core::logistics::Stack::new(RAW, 1000)],
                );
            });
        }

        if recompile_tick.is_some() {
            break;
        }
    }

    assert!(
        saw_user_requested,
        "the arming compile must surface a UserRequested event"
    );
    let decompile_tick = decompile_tick.expect("the reservoir must deplete and decompile");
    let recompile_tick = recompile_tick.expect("the sticky segment must recompile after replenish");
    assert_eq!(
        Some(recompile_tick),
        expected_recompile,
        "recompile must land on the first cadence tick at/after replenishment \
         (decompiled at {decompile_tick})"
    );
    assert!(with_segment(&s.universe, seg, |x| x.is_compiled()));
}

/// Test 2 — one-shot unchanged: the identical depletion scenario with
/// `sticky: false` stays interpreted forever (no candidate, no recompile).
#[test]
fn oneshot_segment_stays_interpreted_after_depletion() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 4))
        .unwrap();
    prime_converter(&mut s.universe, 12);
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(false);
    });
    assert!(with_segment(&s.universe, seg, |x| x.is_compiled()));
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::OneShot)
    );

    let mut decompiled = false;
    for _ in 0..120 {
        let (compiles, decompiles) = tick_core_sticky(&mut s.universe);
        // Replenish right after the decompile so eligibility+precheck WOULD
        // pass at the next cadence — a sticky segment would recompile here, so
        // a passing one-shot test proves the one-shot really stays down.
        if !decompiled
            && decompiles.iter().any(|(sid, r)| {
                *sid == seg && matches!(r, DecompileReason::SourceInputDepleted { .. })
            })
        {
            decompiled = true;
            commit_batch(&mut s.universe, seg, |b| {
                b.storage_push_stacks(
                    factory_types::StorageId::new(0),
                    vec![factory_core::logistics::Stack::new(RAW, 1000)],
                );
            });
        }
        assert!(
            !compiles
                .iter()
                .any(|(sid, tr)| *sid == seg && *tr == CompileTrigger::StickyRecompile),
            "a one-shot segment must never auto-recompile"
        );
    }
    assert!(decompiled, "the reservoir must have depleted");
    assert!(
        !with_segment(&s.universe, seg, |x| x.is_compiled()),
        "a one-shot segment must never recompile"
    );
}

/// Test 3a — opt-out while compiled: `DecompileSegment` on a sticky+compiled
/// segment decompiles AND clears intent, and it never recompiles.
#[test]
fn opt_out_while_compiled_clears_intent() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 200))
        .unwrap();
    prime_converter(&mut s.universe, 12);
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::Sticky)
    );

    // Opt out while compiled.
    commit_batch(&mut s.universe, seg, |b| {
        b.decompile_segment();
    });
    assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::OneShot),
        "a user decompile must clear the standing intent"
    );

    // Never recompiles (reservoir is full, so ONLY the missing intent keeps it
    // down — a non-vacuous check). (The arming UserRequested event may surface
    // on the first drained tick; only an auto-recompile is forbidden.)
    for _ in 0..80 {
        let (compiles, _) = tick_core_sticky(&mut s.universe);
        assert!(
            !compiles
                .iter()
                .any(|(sid, tr)| *sid == seg && *tr == CompileTrigger::StickyRecompile)
        );
    }
    assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
}

/// Test 3b — the early-return trap pin: opt-out while ALREADY interpreted
/// (mid-retry). `DecompileSegment`'s intent clear runs at the op arm BEFORE the
/// `take()`-guarded (no-op) `decompile`, so a sticky-but-decompiled candidate's
/// retries actually stop.
#[test]
fn opt_out_while_interpreted_mid_retry_stops_recompile() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 4))
        .unwrap();
    prime_converter(&mut s.universe, 12);
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });

    // Deplete → sticky+INTERPRETED (mid-retry). Do NOT replenish yet.
    let mut decompiled = false;
    for _ in 0..120 {
        let (_c, decompiles) = tick_core_sticky(&mut s.universe);
        if decompiles
            .iter()
            .any(|(sid, r)| *sid == seg && matches!(r, DecompileReason::SourceInputDepleted { .. }))
        {
            decompiled = true;
            break;
        }
    }
    assert!(decompiled);
    assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::Sticky),
        "the candidate is sticky-but-interpreted"
    );

    // Opt out while interpreted — the intent must clear even though `decompile`
    // no-ops (the `take()` guard). This is the early-return trap.
    commit_batch(&mut s.universe, seg, |b| {
        b.decompile_segment();
    });
    assert_eq!(
        s.universe.segment_compile_intent(seg),
        Some(CompileIntent::OneShot),
        "opt-out on an already-interpreted sticky segment must still clear intent"
    );

    // Replenish generously; a live intent would recompile at the next cadence.
    commit_batch(&mut s.universe, seg, |b| {
        b.storage_push_stacks(
            factory_types::StorageId::new(0),
            vec![factory_core::logistics::Stack::new(RAW, 1000)],
        );
    });
    for _ in 0..80 {
        let (compiles, _) = tick_core_sticky(&mut s.universe);
        assert!(
            compiles.iter().all(|(sid, _)| *sid != seg),
            "retries must have stopped after the opt-out"
        );
    }
    assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
}

/// Test 5a — permanently-ineligible candidate is silent: a sticky segment made
/// structurally ineligible (an unbalanced stray factory) is re-attempted every
/// cadence but the eligibility check fails, emitting nothing.
#[test]
fn permanently_ineligible_sticky_candidate_is_silent() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 200))
        .unwrap();
    prime_converter(&mut s.universe, 12);
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });

    // Break eligibility: add a stray source producing an item nothing consumes
    // (surplus → unbalanced). This non-exempt mutation decompiles via the
    // coarse hook AND leaves the segment permanently ineligible.
    {
        let arc = s.universe.segment(seg).unwrap();
        let mut guard = arc.lock().unwrap();
        let mut m = guard.begin_mutation();
        m.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: PRODUCT,
                quantity: 1,
            }],
            PROCESSOR_CYCLE_TICKS,
            0,
            1,
            s.cfg,
        ));
        m.commit(&s.registry).expect("add stray factory");
    }
    assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
    assert!(
        s.universe.segment_can_compile(seg).unwrap().is_err(),
        "the stray surplus factory must make the segment ineligible"
    );

    // Flush the pending arming (UserRequested) compile + the stray-factory
    // (TopologyChanged) decompile events from the log first.
    tick_core_sticky(&mut s.universe);

    // The candidate stays sticky, so the gate re-attempts every cadence — but
    // eligibility fails, so nothing NEW is emitted across several intervals.
    for _ in 0..(3 * STICKY_RECOMPILE_INTERVAL_TICKS as usize) {
        let (compiles, decompiles) = tick_core_sticky(&mut s.universe);
        assert!(compiles.iter().all(|(sid, _)| *sid != seg));
        assert!(decompiles.iter().all(|(sid, _)| *sid != seg));
        assert!(!with_segment(&s.universe, seg, |x| x.is_compiled()));
    }
}

/// Test 5b — the steady flap-loop pin (the D2a gate in isolation). An
/// eligible-but-browned-out sticky candidate — `is_online` true (eligibility
/// PASSES) yet network satisfaction below full (the plan pass would abort
/// `NoPower`) — is re-attempted every cadence, but the shared plan-pass
/// pre-check DEFERS it: `is_compiled()` stays false, no flap. Once satisfaction
/// recovers, the gate recompiles.
///
/// This is exactly the gap the D2a gate closes: `compile()` itself only checks
/// eligibility (`is_online`), NOT satisfaction, so without the pre-check the
/// gate would compile a browned-out segment that then `AbortBeforeApply`s the
/// same tick — every cadence, forever. The assertion observes the gate's OWN
/// decision (`is_compiled` right after `attempt_sticky_recompiles`, before any
/// wave), so it catches the bypass even though the wave's zero-lifetime
/// suppression would hide the flap's events. Bypassing the pre-check trips the
/// in-loop assert.
#[test]
fn steady_blocked_sticky_candidate_defers_without_flapping() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    // A powered source→sink (the source is the network's generator; the sink a
    // consumer). No external I/O, so the plan-pass pre-check reduces to the
    // brownout check — the cleanest eligible-but-would-abort shape.
    let segment = SegmentBuilder::new()
        .with_id(seg)
        .factory(
            FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
        )
        .factory(
            FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                .with_power_consumer(s.power_node, FACTORY_ENERGY_PER_TICK),
        )
        .connect_factories(0, 0, 1, 0)
        .build();
    s.universe.insert_segment(s.world, seg, segment).unwrap();
    prime_network(&mut s.universe, s.network);
    // Prime at FULL power through the universe wave: the sink becomes online
    // and mid-cycle (eligibility PASSES from here on).
    for _ in 0..15 {
        tick_core(&mut s.universe);
    }
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });
    assert!(with_segment(&s.universe, seg, |x| x.is_compiled()));

    // Force to sticky + INTERPRETED + steady brownout: directly decompile and
    // pin the segment's satisfaction below full. We stop running the wave, so
    // `is_online` stays true (set during priming) — eligibility keeps passing
    // while the plan-pass pre-check reads the sub-full satisfaction.
    with_segment_mut(&s.universe, seg, |x| {
        x.decompile(DecompileReason::NoPower);
        x.set_network_satisfactions(&[512]);
    });
    let _ = s.universe.drain_segment_compile_events();
    let _ = s.universe.drain_segment_decompile_events();

    // Steady block: at each cadence tick the gate re-attempts, but the
    // pre-check DEFERS it — is_compiled stays false. The assert observes the
    // gate's own decision (no wave in between), so bypassing the pre-check
    // trips it here.
    for k in 1..=3u32 {
        s.universe
            .set_current_tick(k * STICKY_RECOMPILE_INTERVAL_TICKS);
        with_segment_mut(&s.universe, seg, |x| x.set_network_satisfactions(&[512]));
        s.universe.attempt_sticky_recompiles();
        assert!(
            !with_segment(&s.universe, seg, |x| x.is_compiled()),
            "the gate must DEFER an eligible-but-browned-out sticky candidate \
             (the plan-pass pre-check reads NoPower) — compiling here is the flap"
        );
        assert!(s.universe.drain_segment_compile_events().is_empty());
    }

    // Recovery: satisfaction returns to full → the gate recompiles at the next
    // cadence, surfacing a StickyRecompile event.
    s.universe
        .set_current_tick(4 * STICKY_RECOMPILE_INTERVAL_TICKS);
    with_segment_mut(&s.universe, seg, |x| x.set_network_satisfactions(&[1024]));
    s.universe.attempt_sticky_recompiles();
    assert!(
        with_segment(&s.universe, seg, |x| x.is_compiled()),
        "the gate must recompile once satisfaction recovers"
    );
    let compiles = s.universe.drain_segment_compile_events();
    assert!(
        compiles
            .iter()
            .any(|(sid, tr)| *sid == seg && *tr == CompileTrigger::StickyRecompile),
        "the self-heal recompile must surface a StickyRecompile event"
    );
}

/// Test 5c (mechanism) — zero-lifetime suppression: a `StickyRecompile` compile
/// that aborts on its FIRST tick has its compile+decompile event pair
/// suppressed; a `UserRequested` compile that same-tick-aborts keeps its pair
/// (suppression is sticky-only). Segment-level, direct.
#[test]
fn zero_lifetime_sticky_compile_pair_is_suppressed_userrequested_is_not() {
    // A powered source→sink segment inserted into the universe (so the power
    // consumer is registered on the network) then locked out; `tick_with_sat`
    // then drives the brownout that makes `run_compiled` abort NoPower on the
    // first compiled tick. Runs the compile with `trigger` and returns the
    // (compile_events, decompile_events) after the aborting brownout tick.
    fn suppression_outcome(trigger: CompileTrigger) -> (Vec<CompileTrigger>, Vec<DecompileReason>) {
        let mut s = make_test_setup();
        let seg_id = SegmentId::new(0, 0);
        let segment = SegmentBuilder::new()
            .with_id(seg_id)
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power_producer(s.power_node, GENERATOR_POWER_OUTPUT),
            )
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power_consumer(s.power_node, FACTORY_ENERGY_PER_TICK),
            )
            .connect_factories(0, 0, 1, 0)
            .build();
        s.universe.insert_segment(s.world, seg_id, segment).unwrap();
        let arc = s.universe.segment(seg_id).unwrap();
        let mut seg = arc.lock().unwrap();
        prime_network(&mut s.universe, s.network);
        for _ in 0..15 {
            tick_with_sat(&mut seg, &s, 1024);
        }
        seg.compile(&s.registry, trigger)
            .expect("primed segment compiles");
        assert_eq!(seg.compile_events(), &[trigger]);
        // First compiled tick under brownout → AbortBeforeApply(NoPower).
        tick_with_sat(&mut seg, &s, 512);
        assert!(!seg.is_compiled());
        (
            seg.compile_events().to_vec(),
            seg.decompile_events().to_vec(),
        )
    }

    // StickyRecompile: the zero-lifetime pair is suppressed — both logs empty.
    let (compiles, decompiles) = suppression_outcome(CompileTrigger::StickyRecompile);
    assert!(
        compiles.is_empty(),
        "the zero-lifetime StickyRecompile compile event must be retracted"
    );
    assert!(
        decompiles.is_empty(),
        "the zero-lifetime decompile event must be suppressed"
    );

    // UserRequested: full observability — both events kept.
    let (compiles, decompiles) = suppression_outcome(CompileTrigger::UserRequested);
    assert_eq!(
        compiles,
        vec![CompileTrigger::UserRequested],
        "a UserRequested compile event is never retracted"
    );
    assert_eq!(
        decompiles,
        vec![DecompileReason::NoPower],
        "a UserRequested same-tick abort keeps its decompile event"
    );
}

/// Test 10 — post-recompile event liveness (the vacuity-trap oracle): after a
/// sticky recompile, a later genuine decompile must ALSO surface — proving the
/// attempt pass indexed the self-healed segment (`compiled_segments` insert), so
/// neither its `SegmentCompiled` nor a subsequent `SegmentDecompiled` strands.
#[test]
fn sticky_recompile_and_later_decompile_both_surface() {
    let mut s = make_test_setup();
    let seg = SegmentId::new(0, 0);
    s.universe
        .insert_segment(s.world, seg, build_converter_segment(seg, s.cfg, 4))
        .unwrap();
    prime_converter(&mut s.universe, 12);
    commit_batch(&mut s.universe, seg, |b| {
        b.compile_segment(true);
    });

    // Deplete → decompile → replenish → sticky recompile (positive event).
    let mut saw_recompile = false;
    let mut replenished = false;
    for _ in 0..200 {
        let (compiles, decompiles) = tick_core_sticky(&mut s.universe);
        if !replenished
            && decompiles.iter().any(|(sid, r)| {
                *sid == seg && matches!(r, DecompileReason::SourceInputDepleted { .. })
            })
        {
            replenished = true;
            commit_batch(&mut s.universe, seg, |b| {
                b.storage_push_stacks(
                    factory_types::StorageId::new(0),
                    vec![factory_core::logistics::Stack::new(RAW, 1000)],
                );
            });
        }
        if compiles
            .iter()
            .any(|(sid, tr)| *sid == seg && *tr == CompileTrigger::StickyRecompile)
        {
            saw_recompile = true;
            break;
        }
    }
    assert!(
        saw_recompile,
        "the self-healed segment must surface its recompile event"
    );
    assert!(with_segment(&s.universe, seg, |x| x.is_compiled()));

    // Force a genuine later decompile via a non-exempt topology batch. Its
    // SegmentDecompiled must surface — it would strand if the recompile had
    // failed to index the segment.
    commit_batch(&mut s.universe, seg, |b| {
        b.add_storage(factory_core::world::mutation::StorageSpec::new(100, s.cfg));
    });
    let (_c, decompiles) = tick_core_sticky(&mut s.universe);
    assert!(
        decompiles
            .iter()
            .any(|(sid, r)| *sid == seg && matches!(r, DecompileReason::TopologyChanged)),
        "a post-recompile decompile must surface (not strand)"
    );
}
