//! Integration tests for the server-only reconfiguration-lock **store**
//! machinery on `SpatialSim`: the normal-apply lazy-prune, handle-scoped
//! removal (cancel / apply-failure), and the station-removal scrub (the ABA
//! defense).
//!
//! The #172 P2 drone-*scheduler* gate that also read this store — it suppressed
//! routing from a supplier slot across the withdraw horizon `[A − D, A]` of a
//! scheduled retype — was removed in #200 P2b (a mid-flight supplier retype is
//! now handled by the P2a withdraw-bounce backstop, not by gating the route).
//! The store itself stays: the #174 player-mutation accept-gate reads it via
//! `SpatialSim::station_slot_reconfig_pending` / `station_reconfig_pending`
//! (see `docs/claude/reconfiguration-lockout.md`). These tests pin the store's
//! lifecycle (install → prune / remove / station-removal) in isolation.

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_drone::SpatialSim;
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    ItemType, Power, ScheduledMutationHandle, SegmentId, StationId, StationRef, StationSlotId,
    Ticks,
};

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_supplier_segment,
};

const ITEM_A: ItemType = 1;
const SUPPLIER_SEG: SegmentId = SegmentId::new(0, 0);
const DEMANDER_SEG: SegmentId = SegmentId::new(1, 0);
const POWER: Power = 5_000;

fn supplier_ref() -> StationRef {
    StationRef {
        segment: SUPPLIER_SEG,
        local: StationId::new(0),
    }
}

/// PULL pair: a supply slot (seg 0, `ITEM_A`, `supplier_items` staged + a
/// source factory) and a demander (seg 1, `ITEM_A`) that owns `demander_drones`
/// drones, on one drone network, with `drone_pipeline_delay = delay`. The
/// demander pulls, so routing is limited by the capacity broadcast (every 10
/// ticks) rather than drone starvation when `demander_drones` is generous.
fn build_pull_pair(
    delay: Ticks,
    supplier_items: u16,
    demander_drones: u16,
) -> (Universe, SpatialSim) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::with_pipeline_delay(delay);
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, POWER);
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, POWER);
    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SUPPLIER_SEG,
        sup_node,
        sup_net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        supplier_items,
        TEST_CFG,
    );
    build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        DEMANDER_SEG,
        dem_net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(20, 0),
        demander_drones,
        TEST_CFG,
    );
    (universe, spatial)
}

/// Cleanup row — **normal apply**: the lock is lazy-pruned at the first
/// scheduler hand-off whose `enqueue_tick` passes `apply_at` (`A`). This is the
/// store-hygiene prune the #174 accept-gate relies on (so its
/// `apply_at_tick > now` query never sees a stale lock).
#[test]
fn reconfig_lock_lazy_pruned_after_apply_window() {
    let (mut universe, mut spatial) = build_pull_pair(1, 1000, 8);
    // One tick so the scheduler pipeline is live (the hand-off prunes).
    spatial.tick(&mut universe);

    let a = universe.current_tick() + 3;
    spatial.install_reconfig_lock(
        supplier_ref(),
        StationSlotId(0),
        ScheduledMutationHandle(7),
        a,
    );
    assert_eq!(spatial.reconfig_lock_count(), 1);

    // Tick to A: the hand-off at that tick computes enqueue_tick = A + 1 > A
    // and prunes the now-closed lock.
    while universe.current_tick() <= a {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        spatial.reconfig_lock_count(),
        0,
        "the lock must be lazy-pruned once apply_at has passed",
    );
}

/// Cleanup rows — **cancel** and **apply-failure**: both route through
/// `remove_reconfig_locks_for_handle`, which drops exactly the handle's
/// lock(s) and leaves others intact (handle-scoped).
#[test]
fn reconfig_lock_removed_by_handle_only() {
    let (universe, mut spatial) = build_pull_pair(1, 1000, 8);
    let a = universe.current_tick() + 100; // far future — not pruned in this test

    // Two overlapping reconfigs on the SAME slot (legal, handle-scoped).
    spatial.install_reconfig_lock(
        supplier_ref(),
        StationSlotId(0),
        ScheduledMutationHandle(1),
        a,
    );
    spatial.install_reconfig_lock(
        supplier_ref(),
        StationSlotId(0),
        ScheduledMutationHandle(2),
        a,
    );
    assert_eq!(spatial.reconfig_lock_count(), 2);

    spatial.remove_reconfig_locks_for_handle(ScheduledMutationHandle(1));
    assert_eq!(
        spatial.reconfig_lock_count(),
        1,
        "only handle 1's lock is removed; handle 2's survives",
    );
    spatial.remove_reconfig_locks_for_handle(ScheduledMutationHandle(2));
    assert_eq!(spatial.reconfig_lock_count(), 0);
}

/// Cleanup row — **target station removal**: removing the locked station drops
/// all its locks (the ABA defense — a reused slot index cannot inherit a
/// removed station's lock, since the scheduler hot path has no live-generation
/// check).
#[test]
fn reconfig_lock_cleared_on_station_removal() {
    let (mut universe, mut spatial) = build_pull_pair(1, 1000, 8);
    let a = universe.current_tick() + 100;
    spatial.install_reconfig_lock(
        supplier_ref(),
        StationSlotId(0),
        ScheduledMutationHandle(1),
        a,
    );
    assert_eq!(spatial.reconfig_lock_count(), 1);

    let mut batch = SegmentMutationBatch::new();
    batch.remove_station(StationId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, SUPPLIER_SEG, batch)
        .expect("supplier segment exists")
        .expect("supplier station removal commits");

    assert_eq!(
        spatial.reconfig_lock_count(),
        0,
        "station removal must drop the removed station's reconfig locks",
    );
}
