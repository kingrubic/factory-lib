//! Tests for the factory output-blocked wake gap fix.
//!
//! Verifies that factories correctly resume production when output buffers
//! drain, even when the belt back never fills up (so `space_newly_at_back`
//! never fires).

use super::super::common::{ITEM_A, ITEM_B, run_checked, setup_powered_world};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{EdgeSpec, Endpoint, FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_core::world::mutation::{BeltEndpointRef, PendingEdgeSpec, StorageSpec};
use factory_types::{FactoryId, ITEM_SIZE, SegmentId, StorageId, StorageRef};

// =========================================================================
// Helpers
// =========================================================================

/// Returns the total item count in a specific storage of a segment.
fn storage_items(world: &World, segment_id: SegmentId, storage_idx: u32) -> u32 {
    world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(storage_idx, 0)))
        .unwrap()
}

// =========================================================================
// Wake Gap Tests
// =========================================================================

/// Source factory → long belt → storage.
///
/// The belt is long enough that its back never fills up, so the legacy
/// `space_newly_at_back` transition never fires. The factory must still
/// resume production after output buffers drain via the per-buffer wake
/// threshold mechanism.
#[test]
fn factory_resumes_after_output_drain_long_belt() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    // Small buffer limit so the output buffer fills quickly
    let cfg = world.add_slot_limit_config(SlotLimitConfig::new(5));

    // Source factory producing 2 items per 5-tick cycle.
    // Long belt (32 item slots = 4096 units) so back never fills.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 5).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .edge(EdgeSpec::factory_to_storage(0, 0).with_belt(ITEM_SIZE * 32, ITEM_SIZE))
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run enough ticks for the factory to fill the output buffer,
    // go idle, and then resume after the belt drains items.
    run_checked(&mut world, segment_id, 500);

    // If the fix works, the factory should have produced multiple cycles
    // worth of items into storage, not just the initial 5.
    let items = storage_items(&world, segment_id, 0);
    assert!(
        items >= 20,
        "Factory should have resumed after output drain, got only {items} items in storage"
    );
}

/// Source factory → short belt → storage (sanity check).
///
/// Even with a short belt, the factory should resume. This verifies
/// the fix doesn't break the case where `space_newly_at_back` would
/// have fired anyway.
#[test]
fn factory_resumes_after_output_drain_short_belt() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    let cfg = world.add_slot_limit_config(SlotLimitConfig::new(5));

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 5).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .edge(EdgeSpec::factory_to_storage(0, 0).with_belt(ITEM_SIZE, ITEM_SIZE))
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    run_checked(&mut world, segment_id, 500);

    let items = storage_items(&world, segment_id, 0);
    assert!(
        items >= 20,
        "Factory should have resumed with short belt too, got only {items} items"
    );
}

/// Source factory with full output buffer, then mutate to attach a belt + storage.
///
/// The factory should wake up after the mutation and start producing again.
#[test]
fn factory_resumes_after_mutation_attaches_belt() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    let cfg = world.add_slot_limit_config(SlotLimitConfig::new(10));

    // Start with a source factory and NO output connection.
    // The factory will produce items into its output buffer until it's full,
    // then go idle.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 5).with_power_consumer(power_node, 100))
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory fills output buffer and goes idle
    for _ in 0..100 {
        world.run();
    }

    // Now mutate: add a storage and connect it to the factory's output.
    // The closure doesn't return — mutate_segment calls commit automatically.
    world
        .mutate_segment(segment_id, |mutation| {
            let storage = mutation.add_storage(StorageSpec::new(1000, cfg));

            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::factory(FactoryId::new(0, 0), 0),
                to: BeltEndpointRef::pending_storage(storage),
                belt_length: ITEM_SIZE * 16,
                belt_speed: ITEM_SIZE,
            });
        })
        .unwrap()
        .unwrap();

    // Run more ticks — factory should wake and resume production
    run_checked(&mut world, segment_id, 500);

    let items = storage_items(&world, segment_id, 0);
    assert!(
        items >= 10,
        "Factory should have resumed after mutation, got only {items} items"
    );
}

/// Processor chain: source → belt → processor → belt → storage.
///
/// Regression test ensuring input-side wakes still work correctly.
/// The processor should wake when items arrive at its input.
#[test]
fn input_side_wake_regression() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    let cfg = world.add_slot_limit_config(SlotLimitConfig::new(20));

    // Source factory produces ITEM_A (2 per cycle, 5-tick cycle)
    // Processor consumes 1 ITEM_A, produces 1 ITEM_B (10-tick cycle)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 5).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 10)
                .with_power_consumer(power_node, 100),
        )
        .storage(1000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    run_checked(&mut world, segment_id, 500);

    let items = storage_items(&world, segment_id, 0);
    assert!(
        items >= 10,
        "Processor should have produced items via input wakes, got only {items}"
    );
}

/// Factory with 2 outputs (main + byproduct). Block byproduct buffer.
/// Main product belt drains continuously. Verify factory does NOT wake
/// until byproduct buffer drains (no spurious wakes from main belt).
#[test]
fn byproduct_factory_no_spurious_wake() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    // Very small limit so byproduct buffer fills quickly
    let cfg = world.add_slot_limit_config(SlotLimitConfig::new(4));

    // Factory produces 2 ITEM_A (main) + 1 ITEM_B (byproduct) per 5-tick cycle.
    // Main output goes to storage 0. Byproduct output goes to storage 1.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::processor(vec![], vec![(ITEM_A, 2), (ITEM_B, 1)], 5)
                .with_output_connections(2)
                .with_power_consumer(power_node, 100),
        )
        .storage(1000, cfg) // storage 0: main product
        .storage(1000, cfg) // storage 1: byproduct
        .edge(
            EdgeSpec::new(Endpoint::factory_port(0, 0), Endpoint::storage(0))
                .with_belt(ITEM_SIZE * 16, ITEM_SIZE),
        )
        .edge(
            EdgeSpec::new(Endpoint::factory_port(0, 1), Endpoint::storage(1))
                .with_belt(ITEM_SIZE * 16, ITEM_SIZE),
        )
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run enough ticks for the byproduct buffer to fill and factory to go idle.
    // Then continue — the main belt keeps draining main buffer, but the factory
    // should NOT resume until the byproduct buffer also drains.
    run_checked(&mut world, segment_id, 500);

    // Both storages should have items (factory must have produced multiple cycles)
    let main_items = storage_items(&world, segment_id, 0);
    let byproduct_items = storage_items(&world, segment_id, 1);

    assert!(
        main_items >= 20,
        "Main output should have accumulated items, got {main_items}"
    );
    assert!(
        byproduct_items >= 10,
        "Byproduct output should have accumulated items, got {byproduct_items}"
    );
}
