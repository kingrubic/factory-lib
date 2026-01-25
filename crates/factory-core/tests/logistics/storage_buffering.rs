//! Integration test for storage-to-factory item flow.
//!
//! Tests that belts can correctly pull items FROM storage containers.
//! This was a bug where belts connected to storage outputs were not woken
//! when items arrived in storage.

use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::ItemType;

const ITEM_A: ItemType = 1;

/// Tests that a belt can pull items from storage to feed a factory.
/// Layout: Source Factory -> Belt -> Storage -> Belt -> Sink Factory
#[test]
fn storage_to_factory_flow() {
    let mut world = World::new();

    // Add power node and network
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 1000)
        .expect("network should exist");

    // Build segment: source -> storage -> sink
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5).with_power_consumer(power_node_id, 100))
        .storage(100)
        .connect_factory_to_storage(0, 0) // source -> storage
        .connect_storage_to_factory(0, 1, 0) // storage -> sink
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Run for enough ticks for items to flow through the system
    // Source produces every 5 ticks, items need to:
    // 1. Travel to storage via belt
    // 2. Be pulled from storage by the next belt
    // 3. Travel to sink factory
    for _ in 0..100 {
        world.run();
    }

    // Verify items have flowed through the system
    // The sink factory should have consumed items (observable via storage count)
    // If items don't flow from storage, they would pile up there
    let storage_count = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    // After 100 ticks with 5-tick cycles:
    // - Source produces 20 items (100/5 cycles)
    // - Sink consumes items at same rate once pipeline is primed
    // - Storage should have some items in transit but not all of them
    // If the bug existed, storage would have all ~20 items backed up
    println!("Storage has {} items after 100 ticks", storage_count);

    // The key assertion: items should have been pulled from storage
    // If the belt couldn't pull, we'd see around 20 items accumulated
    // With working pull, we should see much fewer (items are being consumed)
    assert!(
        storage_count < 15,
        "Items should be flowing through storage, not backing up. Found {} items.",
        storage_count
    );
}

/// Tests storage as a buffer between two factories at different speeds.
/// Fast producer -> Storage -> Slow consumer
#[test]
fn storage_buffers_between_factories() {
    let mut world = World::new();

    // Add power node and network
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 1000)
        .expect("network should exist");

    // Build segment: fast source -> storage -> slow sink
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 2, 5) // Produces 2 items every 5 ticks
                .with_power_consumer(power_node_id, 100),
        )
        .factory(
            FactoryBuilder::sink(vec![(ITEM_A, 1)], 10) // Consumes 1 item every 10 ticks
                .with_power_consumer(power_node_id, 100),
        )
        .storage(1000) // Large buffer
        .connect_factory_to_storage(0, 0)
        .connect_storage_to_factory(0, 1, 0)
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Run simulation
    for _ in 0..200 {
        world.run();
    }

    let storage_count = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    // Producer: 200/5 * 2 = 80 items produced
    // Consumer: 200/10 * 1 = 20 items consumed
    // Net accumulation: 60 items, minus items in transit on belts and in factory buffers
    println!(
        "Storage has {} items buffered after 200 ticks",
        storage_count
    );

    // Items should be accumulating in storage since producer is faster than consumer
    // The exact count depends on belt lengths and buffer sizes, but there should be
    // a significant accumulation (more than just items in transit)
    assert!(
        storage_count > 10,
        "Storage should be buffering items. Found {} items.",
        storage_count
    );
}
