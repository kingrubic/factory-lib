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

    // Create a power node (4 factories at 100 energy each = 400 J/tick)
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, ENERGY_PER_TICK * 4)
        .expect("network should exist");

    // Build and add segment
    let segment = build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        power_node_id,
    );
    let segment_id = world.add_segment(segment).unwrap();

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
