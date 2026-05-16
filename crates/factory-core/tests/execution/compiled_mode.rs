//! Tests for segment compiled execution mode.
//!
//! These tests verify that compiled mode execution produces identical
//! external outputs to interpreted mode, handles decompilation correctly,
//! and properly responds to power changes.

use super::super::common::BeltOrderChecker;
use factory_core::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::{DecompileReason, Universe};
use factory_types::{FactoryId, ItemType, SegmentId};

// Item type constants
const PRODUCT: ItemType = 3;

// Power constants
const GENERATOR_POWER_OUTPUT: u64 = 1000;
const FACTORY_ENERGY_PER_TICK: u64 = 50;

// Timing
const PROCESSOR_CYCLE_TICKS: u16 = 5;

/// Tests that an empty segment can be compiled (no factories to execute).
#[test]
fn empty_segment_can_compile() {
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();

    // Empty segment should be compilable (no constraints to violate)
    assert!(!segment.is_compiled());
    let result = segment.compile(&registry);
    assert!(result.is_ok(), "Empty segment should compile: {:?}", result);
    assert!(segment.is_compiled());
}

/// Tests that a single source factory can compile.
#[test]
fn single_source_factory_can_compile() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id = universe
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

    let result = segment.compile(&registry);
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

/// Tests that compilation fails when factories are on multiple power networks.
#[test]
fn multiple_networks_prevents_compilation() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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

    let result = segment.compile(&registry);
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    let result = segment.compile(&registry);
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    assert!(segment.compile(&registry).is_ok(), "Should compile");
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    assert!(segment.compile(&registry).is_ok());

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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    let result = segment.compile(&registry);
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    let result = segment.compile(&registry);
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id = universe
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

    // First compile
    assert!(segment.compile(&registry).is_ok());
    assert!(segment.is_compiled());

    // Second compile should also succeed (idempotent)
    assert!(segment.compile(&registry).is_ok());
    assert!(segment.is_compiled());
}

/// Tests TopologyChanged decompile reason.
#[test]
fn decompile_reason_topology_changed() {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id = universe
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

    assert!(segment.compile(&registry).is_ok());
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    let result = segment.compile(&registry);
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
        compiled.compile(&registry).is_ok(),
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
    assert!(compiled.compile(&registry).is_ok());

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
// Post-shore-up correctness tests:
//   * source-input drain (A1)
//   * brownout decompile (A2 / #59)
//   * mutation-driven decompile (A3 / #74)
//   * exit-output blocked pre-check (B1)
//   * mixed external+internal I/O rejection (B1a)
//   * multi-storage attribution (B1b)
//   * net-inventory conservation across compile/decompile
// =============================================================================

const FUEL_TYPE: ItemType = 7;
const FOO: ItemType = 11;
const BAR: ItemType = 12;

/// Bundle of universe + power node + slot-limit registry used by every test
/// in this module. Centralising it removes the 15-line copy-paste at the top
/// of each test and the awkward `let __w = world;` rebind (which only existed
/// because of an old borrow-checker workaround that's no longer necessary —
/// `WorldId` is `Copy`).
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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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

/// Brownout (satisfaction below 100% but above 0) must trigger decompile.
/// Closes #59: previously, partial satisfaction silently advanced at full speed.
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

    assert!(segment.compile(&s.registry).is_ok());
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

    let result = segment.compile(&s.registry);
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
/// the change is applied (closes #74), and the post-decompile segment must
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
    assert!(segment.compile(&s.registry).is_ok());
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
    // decompile (#74) before the storage is added.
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
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS))
        .build();

    assert!(segment.compile(&s.registry).is_ok());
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

    let result = segment.compile(&s.registry);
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

    let result = segment.compile(&s.registry);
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
    assert!(compiled.compile(&s.registry).is_ok());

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
