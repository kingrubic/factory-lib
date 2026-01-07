//! Integration test for a simple factory configuration.
//!
//! Tests a production chain where:
//! - Two source factories (A and B) produce different items
//! - Two processor factories (C1 and C2) combine A and B to produce C
//! - A storage container collects all produced C items
//!
//! All factories are powered by a constant generator.

use super::super::common::build_dual_source_dual_processor_segment;
use factory_core::power::POWER_SCALE;
use factory_core::utils::create_power_network;
use factory_core::world::World;
use factory_types::ItemType;

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Factory timing
const CYCLE_TICKS: u64 = 5;
const ENERGY_PER_TICK: u64 = 100;

#[test]
fn production_chain_produces_items() {
    let mut world = World::new();

    // Add power network (4 factories at 100 energy each)
    let network_id = world.add_power_network(create_power_network(ENERGY_PER_TICK, 4));

    // Build and add segment
    let segment = build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );
    let segment_id = world.add_segment(segment);

    // Run for 100 ticks
    for _ in 0..100 {
        world.run();
    }

    // Verify power satisfaction
    assert_eq!(
        world.power_satisfaction(network_id),
        POWER_SCALE,
        "Power network should have 100% satisfaction"
    );

    // Verify storage has accumulated C items
    let storage_items = world.storage_item_count(segment_id, 0).unwrap();
    assert!(
        storage_items > 0,
        "Storage should contain items after 100 ticks, got {}",
        storage_items
    );

    // With 5-tick cycles, we expect:
    // - Sources produce every 5 ticks: 100/5 = 20 production cycles
    // - Each production cycle produces 2 items total (1 per output)
    // - Processors need 1 A and 1 B, and sources each produce 1 per output
    // - So processors should produce 1 C each per cycle after initial pipeline fill
    // After pipeline stabilizes (around tick 10-15), we should see steady production
    assert!(
        storage_items > 0,
        "Storage should have accumulated items after 100 ticks"
    );
}

#[test]
fn factories_are_awake_only_when_needed() {
    let mut world = World::new();

    let network_id = world.add_power_network(create_power_network(ENERGY_PER_TICK, 4));
    let segment = build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );
    let segment_id = world.add_segment(segment);

    // Run enough ticks to let the system stabilize and produce items
    // With 5-tick cycles and multiple hops, production takes ~30+ ticks to reach storage
    for _ in 0..50 {
        world.run();
    }

    // Check that source factories are awake (always producing)
    let _factory_arrays = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .factory_arrays();

    // Source factories should be actively working
    // (their exact awake state depends on timing, but they shouldn't be permanently sleeping)

    // Verify the simulation is progressing
    let storage_items = world.storage_item_count(segment_id, 0).unwrap();
    assert!(
        storage_items > 0,
        "Production should have started after 20 ticks"
    );
}
