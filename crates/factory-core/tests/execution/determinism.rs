//! Tests for segment execution determinism.
//!
//! These tests verify that segments execute deterministically - running two
//! identical segments tick-by-tick produces identical results.

use factory_core::power::PowerNetwork;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_types::{ItemType, SegmentId};

// Item type constants
const FUEL: ItemType = 100;
const RAW_MATERIAL: ItemType = 1;
const INTERMEDIATE: ItemType = 2;
const PRODUCT: ItemType = 3;

// Power constants
const GENERATOR_POWER_OUTPUT: u64 = 1000;
const FACTORY_ENERGY_PER_TICK: u64 = 50;

// Timing
const GENERATOR_CYCLE_TICKS: u64 = 10;
const FUEL_FACTORY_CYCLE_TICKS: u64 = 8;
const PROCESSOR_CYCLE_TICKS: u64 = 5;

/// Helper to compare storage contents between two segments.
#[allow(dead_code)]
fn compare_storage_contents(
    segment_a: &factory_core::world::Segment,
    segment_b: &factory_core::world::Segment,
    storage_idx: usize,
) {
    let storage_a = &segment_a.storages()[storage_idx];
    let storage_b = &segment_b.storages()[storage_idx];

    let total_a = storage_a.total_item_count();
    let total_b = storage_b.total_item_count();

    assert_eq!(
        total_a, total_b,
        "Storage {} total item count differs: {} vs {}",
        storage_idx, total_a, total_b
    );

    // Compare item counts for each item type we care about
    for item_type in [FUEL, RAW_MATERIAL, INTERMEDIATE, PRODUCT] {
        let count_a = storage_a.item_count(item_type);
        let count_b = storage_b.item_count(item_type);
        assert_eq!(
            count_a, count_b,
            "Storage {} item count for type {} differs: {} vs {}",
            storage_idx, item_type, count_a, count_b
        );
    }
}

/// Helper to compare belt contents between two segments.
#[allow(dead_code)]
fn compare_belt_contents(
    segment_a: &factory_core::world::Segment,
    segment_b: &factory_core::world::Segment,
    belt_idx: usize,
) {
    let belt_a = &segment_a.belts()[belt_idx];
    let belt_b = &segment_b.belts()[belt_idx];

    let count_a = belt_a.item_count();
    let count_b = belt_b.item_count();

    assert_eq!(
        count_a, count_b,
        "Belt {} item count differs: {} vs {}",
        belt_idx, count_a, count_b
    );
}

/// Helper to compare all segment state.
#[allow(dead_code)]
fn compare_segment_state(
    segment_a: &factory_core::world::Segment,
    segment_b: &factory_core::world::Segment,
) {
    // Compare current tick
    assert_eq!(
        segment_a.current_tick(),
        segment_b.current_tick(),
        "Current tick differs"
    );

    // Compare all storages
    let storage_count = segment_a.storages().len();
    assert_eq!(
        storage_count,
        segment_b.storages().len(),
        "Storage count differs"
    );
    for idx in 0..storage_count {
        compare_storage_contents(segment_a, segment_b, idx);
    }

    // Compare all belts
    let belt_count = segment_a.belts().len();
    assert_eq!(belt_count, segment_b.belts().len(), "Belt count differs");
    for idx in 0..belt_count {
        compare_belt_contents(segment_a, segment_b, idx);
    }
}

/// Helper to build a complex segment with fuel generators, factories, and routers.
fn build_complex_segment(
    segment_id: SegmentId,
    network_id: factory_core::power::PowerNetworkId,
) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .with_id(segment_id)
        // Storage 0: Fuel source (enough fuel for the entire test)
        .storage_with_items(FUEL, 200)
        // Storage 1: Raw material source
        .storage_with_items(RAW_MATERIAL, 100)
        // Factory 0: Fuel generator - consumes fuel, produces power
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                .with_power(0, network_id)
                .with_power_output(GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: Fuel producer - produces fuel from raw materials
        .factory(
            FactoryBuilder::processor(
                vec![(RAW_MATERIAL, 2)],
                vec![(FUEL, 1)],
                FUEL_FACTORY_CYCLE_TICKS,
            )
            .with_power(FACTORY_ENERGY_PER_TICK, network_id),
        )
        // Factory 2: Intermediate processor - processes raw materials
        .factory(
            FactoryBuilder::processor(
                vec![(RAW_MATERIAL, 1)],
                vec![(INTERMEDIATE, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power(FACTORY_ENERGY_PER_TICK, network_id)
            .with_output_connections(2), // Two output connections for router
        )
        // Factory 3: Product maker A - consumes intermediate
        .factory(
            FactoryBuilder::processor(
                vec![(INTERMEDIATE, 1)],
                vec![(PRODUCT, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power(FACTORY_ENERGY_PER_TICK, network_id),
        )
        // Factory 4: Product maker B - consumes intermediate
        .factory(
            FactoryBuilder::processor(
                vec![(INTERMEDIATE, 1)],
                vec![(PRODUCT, 1)],
                PROCESSOR_CYCLE_TICKS,
            )
            .with_power(FACTORY_ENERGY_PER_TICK, network_id),
        )
        // Storage 2: Fuel collection from fuel producer
        .storage(1000)
        // Storage 3: Product collection A
        .storage(1000)
        // Storage 4: Product collection B
        .storage(1000)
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
        .build()
}

/// Tests that two identical segments produce identical results when run tick-by-tick.
#[test]
fn segment_determinism_with_power_and_routers() {
    // Create a shared power network
    let network = PowerNetwork::new();
    let network_id = factory_core::power::PowerNetworkId(0);

    // Build two identical segments
    let mut segment_a = build_complex_segment(SegmentId(0), network_id);
    let mut segment_b = build_complex_segment(SegmentId(1), network_id);

    // Verify initial state is identical
    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run both segments for many ticks
    let tick_count = 200;
    for tick in 0..tick_count {
        // Update power satisfaction (simulate what World does)
        segment_a.set_network_satisfactions(&[1024]); // 100% satisfaction (1024 = POWER_SCALE)
        segment_b.set_network_satisfactions(&[1024]);

        // Run both segments
        segment_a.run(&[&network]);
        segment_b.run(&[&network]);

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
    let network = PowerNetwork::new();
    let network_id = factory_core::power::PowerNetworkId(0);

    // Build a simpler segment: fuel storage -> generator -> powered factory -> output storage
    let build_segment = |segment_id: SegmentId| {
        SegmentBuilder::new()
            .with_id(segment_id)
            .storage_with_items(FUEL, 100)
            .factory(
                FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                    .with_power(0, network_id)
                    .with_power_output(GENERATOR_POWER_OUTPUT),
            )
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power(FACTORY_ENERGY_PER_TICK, network_id),
            )
            .storage(1000)
            .connect_storage_to_factory(0, 0, 0)
            .connect_factory_to_storage(1, 1)
            .build()
    };

    let mut segment_a = build_segment(SegmentId(0));
    let mut segment_b = build_segment(SegmentId(1));

    // Verify initial state
    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 100 ticks
    for _ in 0..100 {
        segment_a.set_network_satisfactions(&[1024]);
        segment_b.set_network_satisfactions(&[1024]);

        segment_a.run(&[&network]);
        segment_b.run(&[&network]);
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
    let network = PowerNetwork::new();
    let network_id = factory_core::power::PowerNetworkId(0);

    let build_segment = |segment_id: SegmentId| {
        SegmentBuilder::new()
            .with_id(segment_id)
            // Source storage with raw materials
            .storage_with_items(RAW_MATERIAL, 100)
            // Producer factory with 2 outputs
            .factory(
                FactoryBuilder::source(PRODUCT, 1, PROCESSOR_CYCLE_TICKS)
                    .with_power(FACTORY_ENERGY_PER_TICK, network_id)
                    .with_output_connections(2),
            )
            // Consumer A
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power(FACTORY_ENERGY_PER_TICK, network_id),
            )
            // Consumer B
            .factory(
                FactoryBuilder::sink(vec![(PRODUCT, 1)], PROCESSOR_CYCLE_TICKS)
                    .with_power(FACTORY_ENERGY_PER_TICK, network_id),
            )
            // Connect producer outputs to consumers via router
            .connect_factories(0, 0, 1, 0)
            .connect_factories(0, 1, 2, 0)
            .build()
    };

    let mut segment_a = build_segment(SegmentId(0));
    let mut segment_b = build_segment(SegmentId(1));

    assert!(segment_a == segment_b, "Initial segment states differ");

    // Run for 150 ticks
    for tick in 0..150 {
        segment_a.set_network_satisfactions(&[1024]);
        segment_b.set_network_satisfactions(&[1024]);

        segment_a.run(&[&network]);
        segment_b.run(&[&network]);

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
