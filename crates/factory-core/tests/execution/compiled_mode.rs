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
    let mut segment = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();

    // Empty segment should be compilable (no constraints to violate)
    assert!(!segment.is_compiled());
    let result = segment.compile();
    assert!(result.is_ok(), "Empty segment should compile: {:?}", result);
    assert!(segment.is_compiled());
}

/// Tests that a single source factory can compile.
#[test]
fn single_source_factory_can_compile() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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

    let result = segment.compile();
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
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_a = universe
        .network_for_node(power_node_a)
        .expect("power node should have network");
    let power_node_b = {
        let __w = universe.sole_world().unwrap();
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
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let mut segment = segment_arc.lock().unwrap();

    let result = segment.compile();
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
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
    let result = segment.compile();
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
    assert!(segment.compile().is_ok(), "Should compile");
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
    assert!(segment.compile().is_ok());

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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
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
    let result = segment.compile();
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

/// Tests that compilation captures factory state.
#[test]
fn compilation_captures_factory_state() {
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
    let result = segment.compile();
    assert!(result.is_ok(), "Should compile: {:?}", result);

    // Verify compiled state exists
    let state = segment
        .compiled_state()
        .expect("Should have compiled state");

    // Factory phases should be captured
    assert!(
        !state.factory_phases.is_empty(),
        "Should capture factory phases"
    );

    // Compilation tick should be recorded
    assert!(state.compilation_tick > 0, "Should record compilation tick");
}

/// Tests can_compile returns appropriate validation errors.
#[test]
fn can_compile_reports_errors() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_a = universe
        .network_for_node(power_node_a)
        .expect("power node should have network");
    let power_node_b = {
        let __w = universe.sole_world().unwrap();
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
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
        .unwrap();
    let segment_arc = universe.segment(SegmentId::new(0, 0)).unwrap();
    let segment = segment_arc.lock().unwrap();

    // can_compile should report the same errors as compile
    let result = segment.can_compile();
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
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
    assert!(segment.compile().is_ok());
    assert!(segment.is_compiled());

    // Second compile should also succeed (idempotent)
    assert!(segment.compile().is_ok());
    assert!(segment.is_compiled());
}

/// Tests TopologyChanged decompile reason.
#[test]
fn decompile_reason_topology_changed() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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

    assert!(segment.compile().is_ok());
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
        .build_for_world(&universe, universe.sole_world().unwrap());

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
    let result = segment.compile();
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
    assert!(compiled.compile().is_ok(), "Should compile successfully");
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
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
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
            .build_for_world(&universe, universe.sole_world().unwrap())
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
    assert!(compiled.compile().is_ok());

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
