//! Integration test for storage-to-factory item flow.
//!
//! Tests that belts can correctly pull items FROM storage containers.
//! This was a bug where belts connected to storage outputs were not woken
//! when items arrived in storage.

use super::super::common::{ITEM_A, add_power_network_in, run_checked, with_segment};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;

/// Tests that a belt can pull items from storage to feed a factory.
/// Layout: Source Factory -> Belt -> Storage -> Belt -> Sink Factory
#[test]
fn storage_to_factory_flow() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Add power node and network
    let (power_node_id, _network_id) = add_power_network_in(&mut universe, world, 1000);

    // Build segment: source -> storage -> sink
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5).with_power_consumer(power_node_id, 100))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0) // source -> storage
        .connect_storage_to_factory(0, 1, 0) // storage -> sink
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for enough ticks for items to flow through the system
    // Source produces every 5 ticks, items need to:
    // 1. Travel to storage via belt
    // 2. Be pulled from storage by the next belt
    // 3. Travel to sink factory
    run_checked(&mut universe, &mut spatial, segment_id, 100);

    // Verify items have flowed through the system
    // The sink factory should have consumed items (observable via storage count)
    // If items don't flow from storage, they would pile up there
    let storage_count = with_segment(&universe, segment_id, |seg| {
        seg.storages()[0].total_item_count()
    });

    // After 100 ticks with 5-tick cycles:
    // - Source produces 20 items (100/5 cycles)
    // - Sink consumes items at same rate once pipeline is primed
    // - Storage should have some items in transit but not all of them
    // If the bug existed, storage would have all ~20 items backed up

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
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    // Limited buffer config for factories — small buffers force items to flow through storage.
    let buf_cfg = universe.add_slot_limit_config(SlotLimitConfig::new(10));

    // Add power node and network
    let (power_node_id, _network_id) = add_power_network_in(&mut universe, world, 1000);

    // Build segment: fast source -> storage -> slow sink
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 2, 5) // Produces 2 items every 5 ticks
                .with_power_consumer(power_node_id, 100)
                .with_slot_limit_config(buf_cfg),
        )
        .factory(
            FactoryBuilder::sink(vec![(ITEM_A, 1)], 10) // Consumes 1 item every 10 ticks
                .with_power_consumer(power_node_id, 100)
                .with_slot_limit_config(buf_cfg),
        )
        .storage(1000, cfg) // Large buffer
        .connect_factory_to_storage(0, 0)
        .connect_storage_to_factory(0, 1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run simulation
    run_checked(&mut universe, &mut spatial, segment_id, 200);

    let storage_count = with_segment(&universe, segment_id, |seg| {
        seg.storages()[0].total_item_count()
    });

    // Producer: 200/5 * 2 = 80 items produced
    // Consumer: 200/10 * 1 = 20 items consumed
    // Net accumulation: 60 items, minus items in transit on belts and in factory buffers

    // Items should be accumulating in storage since producer is faster than consumer
    // The exact count depends on belt lengths and buffer sizes, but there should be
    // a significant accumulation (more than just items in transit)
    assert!(
        storage_count > 10,
        "Storage should be buffering items. Found {} items.",
        storage_count
    );
}
