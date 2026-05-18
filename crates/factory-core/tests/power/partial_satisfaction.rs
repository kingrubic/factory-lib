//! Tests for power bootstrap scenarios with fuel generators.
//!
//! These tests verify that:
//! 1. Factories can make progress at partial power satisfaction (< 100%)
//! 2. Fuel generators can add capacity to improve satisfaction
//! 3. Power accumulation works correctly over time

use super::super::common::{BeltOrderChecker, run_segment_checked};
use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry};
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{FactoryId, ItemType};

// Item type constants
const COAL: ItemType = 50;
const ITEM_A: ItemType = 1;

/// Tests that factories make progress at partial power satisfaction.
///
/// Setup:
/// - Passive generator provides 50 power
/// - Consumer factory needs 100 power per tick
///
/// Expected behavior:
/// - Initially: satisfaction = 100% (factory is idle, not consuming)
/// - After factory starts: satisfaction = 50% (50 prod / 100 cons)
/// - Factory runs at half speed (accumulates power over time)
/// - Eventually produces items (takes ~2x as long as full power)
#[test]
fn factory_produces_at_partial_satisfaction() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node and network with weak passive generator
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = universe.world_mut(world).unwrap().add_passive_generator(50);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist"); // Only 50% of what consumer needs

    // Build segment with a consumer that needs 100 power
    let segment = SegmentBuilder::new()
        // Factory 0: consumer - needs 100 power, 5-tick cycle
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        // Storage 0: output
        .storage(1000, cfg)
        // Connect: Consumer → Storage
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Initially, factory is idle (hasn't started a cycle yet)
    // So online_consumption = 0, and satisfaction = 100%
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    spatial.tick(&mut universe);
    checker.verify_world(&universe);
    let initial_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        initial_satisfaction, POWER_SCALE,
        "Initial satisfaction should be 100% (idle factory doesn't consume), got {}",
        initial_satisfaction
    );

    // The source factory has no input requirements, so it should start a
    // cycle immediately and report consumption_online by tick 2-3. Track the
    // FIRST tick where satisfaction drops to 50% — pinning this catches a
    // regression where brownout kicks in at the wrong tick or never.
    let mut first_brownout_tick: Option<u32> = None;
    let mut last_satisfaction = initial_satisfaction;
    for tick in 0..30 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);
        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);
        if satisfaction == POWER_SCALE / 2 && first_brownout_tick.is_none() {
            first_brownout_tick = Some(tick);
        }
        last_satisfaction = satisfaction;
    }

    let first = first_brownout_tick
        .expect("Factory should report online and trip 50% brownout within 30 ticks");
    assert!(
        first <= 5,
        "Source factory with no inputs should trip brownout within 5 ticks of \
         starting, got tick {first}"
    );
    assert_eq!(
        last_satisfaction,
        POWER_SCALE / 2,
        "Satisfaction should still be 50% at end of run (factory continues \
         consuming 100 vs 50 produced)"
    );

    // At 50% satisfaction with a 5-tick cycle, each cycle takes ~10 effective
    // ticks. Over ~28 productive ticks (after pipeline fill), expect 2-3
    // outputs. Pin bounds tight enough to catch a regression that drops the
    // factory from "running slow" to "stalled" or "running full speed".
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        (1..=4).contains(&storage_items),
        "Factory at 50% satisfaction should produce 1-4 items in 30 ticks \
         (5-tick cycle × 2x slowdown), got {storage_items}"
    );
}

/// Tests that a coal producer at partial power eventually bootstraps full power.
///
/// Setup:
/// - Passive generator provides 50 power (50% of consumer need)
/// - Coal producer needs 100 power, produces coal
/// - Fuel generator consumes coal, produces 200 power
///
/// Expected behavior:
/// 1. Initially: satisfaction = 50% (only constant gen)
/// 2. Coal producer runs slowly at 50% speed
/// 3. Coal eventually reaches fuel generator
/// 4. Fuel generator starts → satisfaction jumps to 100%+
#[test]
fn partial_power_bootstraps_to_full_power() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    // Create power node and network with weak passive generator
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = universe.world_mut(world).unwrap().add_passive_generator(50);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist"); // Only 50% of what coal producer needs

    // Build segment:
    // CoalProducer(needs 100) → PowerProducer(produces 200)
    let segment = SegmentBuilder::new()
        // Factory 0: coal producer - needs 100 power, produces coal
        .factory(FactoryBuilder::source(COAL, 1, 5).with_power_consumer(power_node_id, 100))
        // Factory 1: fuel generator - consumes coal, produces 200 power
        .factory(FactoryBuilder::sink(vec![(COAL, 1)], 5).with_power_producer(power_node_id, 200))
        // Connect: CoalProducer output 0 → PowerProducer input 0
        .connect_factories(0, 0, 1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Track satisfaction progression
    let mut saw_partial_satisfaction = false;
    let mut saw_full_satisfaction = false;

    // Initial satisfaction should be 50%
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    spatial.tick(&mut universe);
    checker.verify_world(&universe);
    let initial_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    if initial_satisfaction < POWER_SCALE {
        saw_partial_satisfaction = true;
    }

    // Run simulation - coal producer needs ~10 ticks at 50% to complete first cycle
    // Then coal travels to fuel gen, fuel gen starts cycle
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);
        if satisfaction < POWER_SCALE {
            saw_partial_satisfaction = true;
        }
        if satisfaction == POWER_SCALE {
            saw_full_satisfaction = true;
        }
    }

    // Verify we saw the progression
    assert!(
        saw_partial_satisfaction,
        "Should have seen partial satisfaction (< 100%) initially"
    );
    assert!(
        saw_full_satisfaction,
        "Should have reached 100% satisfaction once fuel generator came online"
    );

    // Verify fuel generator is online
    let segment_arc = universe.segment(segment_id).unwrap();
    let guard = segment_arc.lock().unwrap();
    let gen_id = FactoryId::new(1);
    assert!(
        guard.factory_arrays().state(gen_id).unwrap().is_online,
        "Fuel generator should be online"
    );
}

/// Tests that a fuel generator adds capacity when it comes online.
///
/// Setup:
/// - Passive generator providing 100% power for initial demand
/// - Coal source storage (pre-populated)
/// - Fuel generator that consumes coal
/// - Consumer factory that needs more power than passive generator alone provides
///
/// Expected behavior:
/// 1. Initially: satisfaction = 100% (constant gen covers initial demand, no consumer yet)
/// 2. Fuel flows to generator, generator starts
/// 3. Power capacity increases (passive + fuel generator)
/// 4. Even with additional consumers, satisfaction remains high
#[test]
fn fuel_generator_adds_capacity() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node and network with passive generator
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist"); // Constant 100

    // Build segment:
    // Storage(coal) → PowerProducer(produces 200 power) + Consumer(needs 100)
    let segment = SegmentBuilder::new()
        // Storage 0: coal source (100 items)
        .storage_with_items(cfg, COAL, 100)
        // Factory 0: fuel generator - consumes coal, produces 200 power
        .factory(FactoryBuilder::sink(vec![(COAL, 1)], 5).with_power_producer(power_node_id, 200))
        // Factory 1: consumer - needs 100 power
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        // Storage 1: output for consumer
        .storage(1000, cfg)
        // Connect: Storage0 → PowerProducer
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Track states
    let mut saw_fuel_generator_online = false;
    let mut saw_100_satisfaction_with_gen_online = false;

    // Run simulation
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        let segment_arc = universe.segment(segment_id).unwrap();
        let guard = segment_arc.lock().unwrap();
        let gen_id = FactoryId::new(0);
        let is_online = guard.factory_arrays().state(gen_id).unwrap().is_online;
        drop(guard);

        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);

        if is_online {
            saw_fuel_generator_online = true;
            if satisfaction == POWER_SCALE {
                saw_100_satisfaction_with_gen_online = true;
            }
        }
    }

    assert!(
        saw_fuel_generator_online,
        "Fuel generator should have come online"
    );
    assert!(
        saw_100_satisfaction_with_gen_online,
        "Should have 100% satisfaction when fuel generator is online"
    );

    // Verify consumer produced items
    let segment_arc = universe.segment(segment_id).unwrap();
    let guard = segment_arc.lock().unwrap();
    let storage_items = guard.storages()[1].total_item_count();
    assert!(
        storage_items > 0,
        "Consumer should have produced items, got {}",
        storage_items
    );
}

/// Tests that satisfaction improves when fuel generator comes online
/// in a power-constrained scenario.
///
/// Setup:
/// - Two consumers need 200 total power
/// - Passive generator provides only 200 (exactly enough)
/// - Adding a fuel generator increases capacity headroom
#[test]
fn fuel_generator_increases_capacity_headroom() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node and network with passive generator providing exactly enough
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist"); // Covers 2 consumers exactly

    // Build segment with consumers and a fuel generator
    let segment = SegmentBuilder::new()
        // Storage 0: coal source
        .storage_with_items(cfg, COAL, 100)
        // Factory 0: fuel generator
        .factory(FactoryBuilder::sink(vec![(COAL, 1)], 5).with_power_producer(power_node_id, 150))
        // Factory 1: consumer 1
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        // Factory 2: consumer 2
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        // Storage 1: output
        .storage(1000, cfg)
        // Connect: Storage0 → PowerProducer
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer1 → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Initial satisfaction should be 100% (200/200)
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    spatial.tick(&mut universe);
    checker.verify_world(&universe);
    let initial_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        initial_satisfaction, POWER_SCALE,
        "Initial satisfaction should be 100%"
    );

    // Run until fuel generator comes online
    let mut saw_generator_online = false;
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        let segment_arc = universe.segment(segment_id).unwrap();
        let guard = segment_arc.lock().unwrap();
        let gen_id = FactoryId::new(0);
        if guard.factory_arrays().state(gen_id).unwrap().is_online {
            saw_generator_online = true;
            break;
        }
    }

    assert!(
        saw_generator_online,
        "Fuel generator should have come online"
    );

    // Satisfaction should still be 100% (now with extra headroom)
    let final_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        final_satisfaction, POWER_SCALE,
        "Satisfaction should remain 100% with extra capacity"
    );
}

/// Tests that a consumer factory without a network_id is treated as NoPower.
///
/// A consumer factory that has `PowerRole::consumer(power)` but no `network_id`
/// should have 0% satisfaction and make no progress (NoPower status).
/// This differs from `PowerRole::None` which runs at full speed.
#[test]
fn consumer_without_network_is_no_power() {
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
    use factory_core::production::{FactoryArrays, FactoryStatus};
    use factory_core::world::Segment;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{ItemBatch, PowerRole, SlotLimitConfigId};

    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    // Create a segment directly with a consumer factory that has no network_id
    let mut segment = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_factory(FactorySpec {
        input_requirements: Some(vec![]),
        output_products: Some(vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }]),
        power_role: PowerRole::consumer(100), // Is a consumer
        power_node_id: None,                  // But has no power node
        ticks_per_cycle: 5,
        num_inputs: 0,
        num_outputs: 1,
        slot_limit_config_id: SlotLimitConfigId(0),
        output_stack_size: None,
        input_filters: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    });
    let result = mutation.commit_default().unwrap();
    let factory_id = result.factory(pending).unwrap();

    // Run some ticks
    let networks = [];
    run_segment_checked(&mut segment, &networks, 20);

    // Factory should have NoPower status
    let status = segment.factory_status(factory_id, &registry);
    assert_eq!(
        status,
        Some(FactoryStatus::NoPower),
        "consumer without network_id should have NoPower status"
    );

    // Factory satisfaction should be 0
    let satisfaction = segment.factory_satisfaction(factory_id);
    assert_eq!(
        satisfaction, 0,
        "consumer without network_id should have 0 satisfaction"
    );

    // Factory should NOT have started a cycle (remaining = 0 means no cycle started)
    // With NoPower, the factory never calls start_cycle(), so remaining stays at initial 0
    let remaining = segment
        .factory_arrays()
        .remaining_ticks_in_cycle(factory_id);
    assert_eq!(
        remaining, 0,
        "consumer without power should not have started a cycle"
    );
}

/// Tests that PowerRole::None factories run at full speed regardless of network_id.
///
/// Factories with `PowerRole::None` are power-independent and should always
/// run at 100% satisfaction, even if they have no network_id.
#[test]
fn power_role_none_runs_at_full_speed() {
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
    use factory_core::production::{FactoryArrays, FactoryStatus};
    use factory_core::world::Segment;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{ItemBatch, PowerRole, SlotLimitConfigId};

    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    // Create a segment directly with a factory that has PowerRole::None
    let mut segment = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_factory(FactorySpec {
        input_requirements: Some(vec![]),
        output_products: Some(vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }]),
        power_role: PowerRole::None, // Not a consumer
        power_node_id: None,
        ticks_per_cycle: 5,
        num_inputs: 0,
        num_outputs: 1,
        slot_limit_config_id: SlotLimitConfigId(0),
        output_stack_size: None,
        input_filters: None,
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    });
    let result = mutation.commit_default().unwrap();
    let factory_id = result.factory(pending).unwrap();

    // Factory satisfaction should be 100% (POWER_SCALE)
    let satisfaction = segment.factory_satisfaction(factory_id);
    assert_eq!(
        satisfaction, POWER_SCALE,
        "PowerRole::None should have 100% satisfaction"
    );

    // Run some ticks - factory should make progress
    let networks = [];
    run_segment_checked(&mut segment, &networks, 10);

    // Factory should NOT be NoPower (it should be producing or waiting for output space)
    let status = segment.factory_status(factory_id, &registry);
    assert_ne!(
        status,
        Some(FactoryStatus::NoPower),
        "PowerRole::None should never be NoPower"
    );
}
