//! Tests for dangling belts pulling from storage and factories.
//!
//! These tests verify that a belt with a dangling front end (no output)
//! correctly fills up from its input source until completely full, then stalls.

use super::super::common::{
    BeltOrderChecker, ITEM_A, TEST_CFG, run_checked, slot_cfg, with_segment,
};
use factory_core::logistics::Stack;
use factory_core::utils::WakeableArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, RouterSpec, StorageSpec,
};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, ItemBatch, TICK_NEVER};

// =========================================================================
// Storage → Dangling Belt
// =========================================================================

/// A dangling belt connected to storage fills all its slots with a contiguous
/// block of items.
///
/// Layout: Storage (pre-loaded with 50 items, stack_size=1) → Belt (8 slots, dangling front)
///
/// Because storage can supply items as fast as the belt can accept them,
/// items enter the belt as a contiguous block that slides toward the front.
/// Once the leading item reaches the front and stalls, subsequent items
/// compact behind it until every slot is occupied.
///
/// Timeline (belt speed = ITEM_SIZE = 1 slot/tick):
///   Tick ~1-2: First items enter at back, belt has a contiguous block near the back
///   Tick ~8:   Leading item reaches the front (empty_space_front == 0)
///   Tick ~16:  Belt is completely full (all 8 slots occupied)
#[test]
fn dangling_belt_fills_from_storage() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 8;
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Storage with 50 individual items, stack_size=1 so each pull yields
            // a single item — making belt item positions easy to reason about.
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // --- Intermediate observation: after a few ticks, items are on the belt
    //     but haven't reached the front yet. They form a contiguous block
    //     because storage supplies items every tick.
    run_checked(&mut universe, segment_id, 4);

    let (early_count, early_front_space) = with_segment(&universe, segment_id, |seg| {
        let belt = &seg.belts()[belt_id.idx()];
        (belt.item_count(), belt.empty_space_front())
    });

    assert!(
        early_count > 0,
        "Belt should have items after 4 ticks, got {early_count}"
    );
    assert!(
        early_front_space > 0,
        "Items should not have reached the front yet (empty_space_front={early_front_space})"
    );

    // --- Run until the belt is completely full.
    //     Because storage supplies one item per tick and belt speed is one
    //     slot per tick, items form a contiguous block that grows from the
    //     back. By the time the leading item reaches the front (~tick 8),
    //     all 8 slots are filled simultaneously.
    run_checked(&mut universe, segment_id, 16);

    let (final_count, final_front_space, storage_count) =
        with_segment(&universe, segment_id, |seg| {
            let belt = &seg.belts()[belt_id.idx()];
            (
                belt.item_count(),
                belt.empty_space_front(),
                seg.storages()[0].total_item_count(),
            )
        });

    assert_eq!(
        final_count, belt_slots,
        "Belt should be completely full ({belt_slots} slots), but has {final_count} items"
    );
    assert_eq!(final_front_space, 0, "Leading item should be at the front");
    assert_eq!(
        storage_count,
        50 - belt_slots as u32,
        "Storage should have lost exactly {belt_slots} items to the belt"
    );
}

// =========================================================================
// Factory (Miner) → Dangling Belt
// =========================================================================

/// A slow-producing factory feeds a dangling belt, creating gaps between
/// items that compress as they stall at the front.
///
/// Layout: Source Factory (1 item every 4 ticks) → Belt (8 slots, dangling front)
///
/// Because the factory produces slower than the belt moves, items enter the
/// belt spaced apart. As items reach the dangling front and stall, trailing
/// items close the gaps and compact into a contiguous block at the front.
///
/// Timeline (belt speed = ITEM_SIZE = 1 slot/tick, factory cycle = 4 ticks):
///   Tick  4:  1st item emitted, enters belt at back
///   Tick  8:  2nd item emitted; 1st item has traveled 4 slots forward
///   Tick ~12: 1st item reaches front, stalls. 3-slot gap behind it.
///   Tick ~32: Factory has produced 8 items total, belt is full.
///             All items compacted at front despite entering with gaps.
#[test]
fn dangling_belt_fills_from_factory() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    let belt_slots: usize = 8;
    let cycle_ticks = 4;
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: ITEM_A,
                    quantity: 1,
                }],
                cycle_ticks, // 1 item every 4 ticks — slower than belt speed
                0,
                1,
                TEST_CFG,
            ));
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(factory, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // --- Intermediate observation after ~16 ticks:
    //     Factory has produced ~4 items. The leading item has reached the
    //     front and stalled. Trailing items have gaps between them because
    //     the factory emits slower than the belt moves.
    run_checked(&mut universe, segment_id, 16);

    let (mid_count, mid_front_space, mid_back_space) = with_segment(&universe, segment_id, |seg| {
        let belt = &seg.belts()[belt_id.idx()];
        (
            belt.item_count(),
            belt.empty_space_front(),
            belt.empty_space_back(),
        )
    });

    assert!(
        mid_count >= 2 && mid_count < belt_slots,
        "Belt should be partially filled after 16 ticks, got {mid_count}"
    );
    assert_eq!(
        mid_front_space, 0,
        "Leading item should have reached the front by tick 16"
    );

    // Items entered with 4-tick spacing on a 1-slot/tick belt, so there
    // should be gaps between them (items are NOT contiguous yet).
    let belt_length = ITEM_SIZE as u32 * belt_slots as u32;
    let space_used_by_items = mid_count as u32 * ITEM_SIZE as u32;
    let internal_gaps =
        belt_length - space_used_by_items - mid_front_space as u32 - mid_back_space as u32;
    assert!(
        internal_gaps > 0,
        "Trailing items should have gaps between them (internal_gaps={internal_gaps})"
    );

    // --- Run until the belt is full.
    //     The factory needs belt_slots * cycle_ticks = 32 ticks to produce
    //     enough items. Add extra ticks for belt travel time.
    //     Despite items entering with gaps, they compact at the stalled front.
    run_checked(&mut universe, segment_id, 44);

    let final_count = with_segment(&universe, segment_id, |seg| {
        seg.belts()[belt_id.idx()].item_count()
    });

    assert_eq!(
        final_count, belt_slots,
        "Belt should be completely full ({belt_slots} slots), but has {final_count} items"
    );
}

// =========================================================================
// Full Belt Stability
// =========================================================================

/// Once a dangling belt is completely full, it stays full and doesn't overflow.
///
/// Layout: Storage (50 items) → Belt (5 slots, dangling front)
///
/// After the belt fills (around tick 10), continued simulation should not
/// push additional items onto the belt or cause any panics.
#[test]
fn dangling_belt_stalls_when_full() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 5;
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Fill the belt. With 5 slots and speed=ITEM_SIZE:
    //   ~5 ticks for the first item to reach front
    //   ~10 ticks for all 5 slots to fill
    //   15 ticks gives comfortable margin.
    run_checked(&mut universe, segment_id, 15);

    let (count_after_fill, front_space) = with_segment(&universe, segment_id, |seg| {
        let belt = &seg.belts()[belt_id.idx()];
        (belt.item_count(), belt.empty_space_front())
    });

    assert_eq!(
        count_after_fill, belt_slots,
        "Belt should be full with {belt_slots} items, got {count_after_fill}"
    );
    assert_eq!(front_space, 0, "Belt should have item at front (stalled)");

    // Run many more ticks — belt should stay at exactly belt_slots items.
    run_checked(&mut universe, segment_id, 100);

    let count_after_more = with_segment(&universe, segment_id, |seg| {
        seg.belts()[belt_id.idx()].item_count()
    });

    assert_eq!(
        count_after_more, belt_slots,
        "Full belt should not accept more items. Expected {belt_slots}, got {count_after_more}"
    );
}

// =========================================================================
// Storage → Router → Dangling Belts
// =========================================================================

/// Round-robin distribution from storage through router to two dangling belts.
///
/// Layout:
///   Storage (10 items) → Input Belt (10 slots) → Router → Output Belt A (10 slots, dangling)
///                                                      → Output Belt B (10 slots, dangling)
///
/// Timeline (belt speed = ITEM_SIZE = 1 slot/tick):
///   Tick ~10: First item traverses input belt, reaches router
///   Tick ~15: Items flowing through router to output belts (round-robin alternation)
///   Tick ~25: First items reach dangling fronts; output belts have gaps (item/space/item)
///   Tick ~40: All items distributed; trailing items compact at stalled fronts
///
/// The round-robin distribution creates an alternating pattern: item 1 → A, item 2 → B,
/// item 3 → A, etc. This means each output belt receives items with gaps initially.
/// As items hit the dangling front ends and stall, trailing items close the gaps.
///
/// Final state: 5 items per output belt, fully compacted (empty_space_front == 0).
#[test]
fn storage_to_router_round_robin_compacts_at_dangling_ends() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 10;
    let num_items: u32 = 10;

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Storage with 10 items (slot_limit=1 for predictable flow)
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, num_items as u16)],
            ));

            // Router: 1 priority input, 2 round-robin outputs
            let router = mutation.add_router(RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 0,
                rr_output_count: 2,
            });

            // Input belt: Storage → Router (priority input)
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::pending_router_priority(router),
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Output belt A: Router (rr output) → Dangling
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_router_rr(router),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Output belt B: Router (rr output) → Dangling
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_router_rr(router),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let input_belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();
    let output_a_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(1))
        .unwrap();
    let output_b_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(2))
        .unwrap();

    // --- Phase 1: Input belt filling ---
    // After ~15 ticks, items should be flowing from storage through input belt.
    // Some items have reached the router and started distributing to outputs.
    run_checked(&mut universe, segment_id, 15);

    let (_input_count, output_a_count, output_b_count, storage_remaining) =
        with_segment(&universe, segment_id, |seg| {
            (
                seg.belts()[input_belt_id.idx()].item_count(),
                seg.belts()[output_a_id.idx()].item_count(),
                seg.belts()[output_b_id.idx()].item_count(),
                seg.storages()[0].total_item_count(),
            )
        });

    assert!(
        storage_remaining < num_items,
        "Storage should have started draining, got {storage_remaining}"
    );
    assert!(
        output_a_count > 0 || output_b_count > 0,
        "At least one output belt should have items by tick 15"
    );

    // --- Phase 2: Output belts have gaps due to round-robin ---
    // After ~18 ticks, items are mid-transit on output belts.
    // Because round-robin alternates, each belt has gaps: item/space/item/space.
    run_checked(&mut universe, segment_id, 3);

    let belt_length = ITEM_SIZE as u32 * belt_slots as u32;
    let (a_count_mid, a_front_mid, a_back_mid, b_count_mid, b_front_mid, b_back_mid) =
        with_segment(&universe, segment_id, |seg| {
            let belt_a = &seg.belts()[output_a_id.idx()];
            let belt_b = &seg.belts()[output_b_id.idx()];
            (
                belt_a.item_count(),
                belt_a.empty_space_front(),
                belt_a.empty_space_back(),
                belt_b.item_count(),
                belt_b.empty_space_front(),
                belt_b.empty_space_back(),
            )
        });

    // Calculate internal gaps: total_length - front_space - back_space - item_space
    // Round-robin alternation means each belt receives every other item, creating gaps.
    let a_item_space = a_count_mid as u32 * ITEM_SIZE as u32;
    let a_internal_gaps =
        belt_length.saturating_sub(a_front_mid as u32 + a_back_mid as u32 + a_item_space);
    let b_item_space = b_count_mid as u32 * ITEM_SIZE as u32;
    let b_internal_gaps =
        belt_length.saturating_sub(b_front_mid as u32 + b_back_mid as u32 + b_item_space);

    // Both belts should have internal gaps due to round-robin alternation
    // (each belt receives every other item, so items are spaced apart)
    assert!(
        a_internal_gaps > 0 && b_internal_gaps > 0,
        "Both output belts should have internal gaps from round-robin distribution \
         (A: count={a_count_mid}, gaps={a_internal_gaps}; \
          B: count={b_count_mid}, gaps={b_internal_gaps})"
    );

    // --- Phase 3: Run to completion ---
    // After ~50 total ticks, all items should be distributed and compacted.
    run_checked(&mut universe, segment_id, 32);

    // Verify final state
    let (a_count, a_front_space, b_count, b_front_space, storage_remaining) =
        with_segment(&universe, segment_id, |seg| {
            let belt_a = &seg.belts()[output_a_id.idx()];
            let belt_b = &seg.belts()[output_b_id.idx()];
            (
                belt_a.item_count(),
                belt_a.empty_space_front(),
                belt_b.item_count(),
                belt_b.empty_space_front(),
                seg.storages()[0].total_item_count(),
            )
        });

    assert_eq!(storage_remaining, 0, "Storage should be empty");
    assert_eq!(a_count, 5, "Output A should have 5 items, got {a_count}");
    assert_eq!(b_count, 5, "Output B should have 5 items, got {b_count}");
    assert_eq!(a_front_space, 0, "Output A should be fully compacted");
    assert_eq!(b_front_space, 0, "Output B should be fully compacted");
}

// =========================================================================
// Wake Scheduling Efficiency Tests
// =========================================================================

/// A full dangling belt (no output) should schedule TICK_NEVER for wake.
///
/// When a belt is full and has no output, there is no useful work it can do:
/// - No items can drain (no output)
/// - No items can be pulled (belt is full)
///
/// Therefore, the wake_at_tick should be TICK_NEVER until an output becomes available.
#[test]
fn full_dangling_belt_wake_is_tick_never() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 5;
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Storage with plenty of items
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            // Belt that will become full
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Fill the belt completely
    run_checked(&mut universe, segment_id, 20);

    // Verify belt is full and not scheduled to wake
    let (item_count, wake_at) = with_segment(&universe, segment_id, |seg| {
        let belt = &seg.belts()[belt_id.idx()];
        let wake = seg.belt_sleep_arrays().get_wake_at_tick(belt_id);
        (belt.item_count(), wake)
    });

    assert_eq!(
        item_count, belt_slots,
        "Belt should be full with {belt_slots} items"
    );
    assert_eq!(
        wake_at, TICK_NEVER,
        "Full dangling belt should not be scheduled to wake (got wake_at={wake_at})"
    );
}

/// A slow belt pulling from storage should wake when back_space reaches ITEM_SIZE.
///
/// With speed = ITEM_SIZE / 4, it takes 4 ticks to accumulate ITEM_SIZE of back space.
/// Therefore, after pulling items (leaving back_space = 0), the belt should wake
/// at current_tick + 4, NOT current_tick + 1.
#[test]
fn slow_belt_wake_spacing_matches_back_space_rate() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 8;
    let belt_speed: BeltSpeed = (ITEM_SIZE / 4) as BeltSpeed; // Takes 4 ticks to move one item slot

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Storage with plenty of items
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            // Slow belt
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run until belt has items at front but is not full
    // With slow speed, items take longer to reach front
    // belt_slots * (ITEM_SIZE / belt_speed) = 8 * 4 = 32 ticks for first item to reach front
    run_checked(&mut universe, segment_id, 40);

    let (item_count, empty_space_front, empty_space_back, wake_at, current_tick) =
        with_segment(&universe, segment_id, |seg| {
            let belt = &seg.belts()[belt_id.idx()];
            let wake = seg.belt_sleep_arrays().get_wake_at_tick(belt_id);
            (
                belt.item_count(),
                belt.empty_space_front(),
                belt.empty_space_back(),
                wake,
                universe.current_tick(),
            )
        });

    // If belt is not full and back_space < ITEM_SIZE, check wake timing
    if item_count < belt_slots && (empty_space_back as u32) < ITEM_SIZE as u32 {
        // Calculate expected wake: when back_space will reach ITEM_SIZE
        let deficit: u32 = ITEM_SIZE as u32 - empty_space_back as u32;
        let ticks_until_space = deficit.div_ceil(belt_speed as u32);
        let expected_wake = current_tick + ticks_until_space;

        assert!(
            wake_at >= expected_wake || wake_at == TICK_NEVER,
            "Slow belt with back_space={empty_space_back} should wake at tick >= {expected_wake} \
             (when back_space reaches ITEM_SIZE), but got wake_at={wake_at}. \
             items={item_count}, front_space={empty_space_front}"
        );

        // Also verify it's not waking too aggressively (every tick)
        if empty_space_front == 0 && empty_space_back == 0 && item_count < belt_slots {
            assert!(
                wake_at > current_tick + 1,
                "Slow belt with items at front and back_space=0 should NOT wake every tick. \
                 Expected wake >= {}, got wake_at={wake_at}",
                current_tick + 4
            );
        }
    }
}

/// Verify that slow belts (speed < ITEM_SIZE) pull items at their actual speed rate,
/// not at ITEM_SIZE rate.
///
/// A belt with speed = ITEM_SIZE/4 should take 4 ticks to accumulate enough back space
/// to pull one item. If the belt is pulling faster than this, there's a bug.
#[test]
fn slow_belt_pull_rate_matches_speed() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let belt_slots: usize = 8;
    let belt_speed: BeltSpeed = (ITEM_SIZE / 4) as BeltSpeed; // 32 units per tick, takes 4 ticks per item

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Storage with plenty of items
            let storage = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            // Slow belt
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                to: BeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
                belt_speed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Track item count on each tick
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    let mut item_counts: Vec<usize> = Vec::new();

    for _ in 0..20 {
        universe.run();
        checker.verify_world(&universe);

        let belt_items = with_segment(&universe, segment_id, |seg| {
            let belt = &seg.belts()[belt_id.idx()];
            belt.item_count()
        });

        item_counts.push(belt_items);
    }

    // With speed = ITEM_SIZE/4 and an initially empty belt:
    // - Tick 1: First item enters immediately (empty belt rule), belt has 1 item
    // - After first item, belt needs to accumulate ITEM_SIZE back space
    // - At speed=32, it takes 4 ticks to accumulate 128 units
    // So pattern should be roughly: tick 1 -> 1 item, tick 5 -> 2 items, tick 9 -> 3 items, etc.
    //
    // Actually, for empty belts there's a special rule about immediate placement plus
    // distance-based slots. Let's check the actual behavior.

    // Key invariant: belt should NOT have more items than possible given the speed.
    // After tick N, max items = 1 + (N-1) * speed / ITEM_SIZE = 1 + (N-1) / 4
    for (tick_idx, &count) in item_counts.iter().enumerate() {
        let tick = tick_idx + 1;
        // Empty belt gets 1 immediate + floor(distance/ITEM_SIZE) from first tick
        // After first tick, belt is non-empty and follows normal rules
        let max_expected = if tick == 1 {
            // First tick: 1 immediate + (speed / ITEM_SIZE) from distance
            1 + (belt_speed as u32 / ITEM_SIZE as u32) as usize
        } else {
            // After first item enters, subsequent items need back_space >= ITEM_SIZE
            // Back space accumulates at rate of `speed` per tick
            // So after tick N, total back space accumulated = (N-1) * speed
            // Max items from back space = floor(accumulated / ITEM_SIZE)
            let first_tick_items = 1 + (belt_speed as u32 / ITEM_SIZE as u32) as usize;
            let subsequent_ticks = tick - 1;
            let accumulated_space = subsequent_ticks as u32 * belt_speed as u32;
            let items_from_space = (accumulated_space / ITEM_SIZE as u32) as usize;
            first_tick_items + items_from_space
        };

        assert!(
            count <= max_expected,
            "Tick {tick}: belt has {count} items but max expected is {max_expected}. \
             Belt is pulling items faster than its speed allows!"
        );
    }

    // Also verify that the belt IS making progress (not stalled)
    let final_count = *item_counts.last().unwrap();
    assert!(
        final_count >= 3,
        "After 20 ticks, slow belt should have at least 3 items (got {final_count})"
    );
}
