//! (#172 P2) Integration tests for the server-only supplier reconfiguration
//! lock the drone scheduler honors.
//!
//! The lock suppresses routing from a supply slot across the withdraw horizon
//! `[A − D, A]` of a scheduled retype (`A` = apply tick, `D` =
//! `drone_pipeline_delay`), so no routed flight's withdraw can land at/after
//! the retype and orphan its paired deposit — the #170/#167 phantom.
//!
//! These drive the REAL scheduler (`SpatialSim::tick`): a synthetic-flight
//! injection creates the flight row at injection rather than at the
//! scheduler's decision, so it could not exercise the pre-dispatch gate (the
//! design's explicit requirement). A PULL topology (the demander owns drones)
//! routes reliably every `CAPACITY_BROADCAST_INTERVAL` (= 10) ticks, so a
//! `D = 20` window spans ≥ 2 broadcasts and the gate's effect is observable.

use std::collections::BTreeSet;

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_spatial::SpatialSim;
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, Power, ScheduledMutationHandle, SegmentId, StationId,
    StationRef, StationSlotId, Ticks,
};

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_supplier_segment,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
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

fn supplier_slot_item_type(universe: &Universe) -> Option<ItemType> {
    universe
        .segment(SUPPLIER_SEG)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_item_type(StationId::new(0), StationSlotId(0))
}

fn active_flight_keys(spatial: &SpatialSim) -> BTreeSet<(DroneNetworkId, FlightId)> {
    spatial
        .active_flights()
        .map(|af| (af.flight.network_id, af.flight.flight_id))
        .collect()
}

/// Runs the single-pair scenario for a fixed number of ticks and returns the
/// total number of distinct flights the real scheduler routes. When
/// `hold_supplier_locked` is set, a supplier reconfiguration lock is
/// re-installed every tick with a rolling `apply_at = now + D` so its window
/// `[A − D, A]` always covers the next enqueue tick — i.e. the supplier is
/// held perpetually under reconfiguration across the whole observation. (One
/// supplier:demander pair ⇒ every flight is the supplier→demander flight, so
/// a raw flight count is exactly the supplier's routing.)
///
/// `D = 4` keeps deliveries fast so the unlocked control's demand regenerates
/// and it routes continuously — the non-vacuity baseline against which the
/// held-locked suppression (zero flights) is meaningful.
fn flights_routed(hold_supplier_locked: bool) -> usize {
    const DELAY: Ticks = 4;
    let (mut universe, mut spatial) = build_pull_pair(DELAY, 2000, 50);

    let mut seen: BTreeSet<(DroneNetworkId, FlightId)> = BTreeSet::new();
    for _ in 0..150 {
        if hold_supplier_locked {
            // Roll the lock forward each tick so the window always covers the
            // imminent enqueue — the supplier never leaves the [A − D, A]
            // gate. (Re-installing the same handle overwrites `apply_at`.)
            let a = universe.current_tick() + DELAY;
            spatial.install_reconfig_lock(
                supplier_ref(),
                StationSlotId(0),
                ScheduledMutationHandle(1),
                a,
            );
        }
        spatial.tick(&mut universe);
        for key in active_flight_keys(&spatial) {
            seen.insert(key);
        }
    }
    seen.len()
}

/// The #170/#167 regression. WITHOUT a lock the real scheduler routes flights
/// from the supplier (the routing whose withdraw would race a same-window
/// retype — the hazard). With the supplier held under a reconfiguration lock,
/// the gate suppresses ALL of that routing, so no withdraw can race the retype
/// and orphan a deposit. The unlocked control proves the suppression is
/// load-bearing (not a vacuous pass).
#[test]
fn reconfig_lock_suppresses_supplier_routing() {
    let control = flights_routed(false);
    assert!(
        control > 0,
        "control (non-vacuity): the scheduler MUST route supplier flights absent the lock — \
         without this the suppression assertion below is vacuous",
    );

    let locked = flights_routed(true);
    assert_eq!(
        locked, 0,
        "a supplier held under a reconfiguration lock must route ZERO flights (control \
         routed {control})",
    );
}

/// End-to-end: with the lock installed, schedule + apply the actual supplier
/// retype at `A` through the scheduled commit path, and confirm the retype
/// lands and the lock is lazy-pruned afterward (no leak).
#[test]
fn reconfig_lock_retype_applies_and_prunes() {
    const DELAY: Ticks = 8;
    let (mut universe, mut spatial) = build_pull_pair(DELAY, 1000, 50);
    for _ in 0..40 {
        spatial.tick(&mut universe);
    }
    let a = universe.current_tick() + DELAY + 2; // ≥ the P1 floor
    spatial.install_reconfig_lock(
        supplier_ref(),
        StationSlotId(0),
        ScheduledMutationHandle(1),
        a,
    );
    assert_eq!(supplier_slot_item_type(&universe), Some(ITEM_A));

    let mut applied = false;
    for _ in 0..(DELAY + 6) {
        if universe.current_tick() == a && !applied {
            let mut batch = SegmentMutationBatch::new();
            batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(ITEM_B));
            spatial
                .commit_segment_batch_paired_scheduled(&mut universe, SUPPLIER_SEG, batch)
                .expect("supplier segment exists")
                .expect("scheduled retype commits");
            applied = true;
        }
        spatial.tick(&mut universe);
    }
    assert!(applied, "the scheduled retype must have applied at A={a}");
    assert_eq!(
        supplier_slot_item_type(&universe),
        Some(ITEM_B),
        "the scheduled retype must have changed the slot's item_type",
    );
    assert_eq!(
        spatial.reconfig_lock_count(),
        0,
        "the lock must be lazy-pruned once its apply window passed",
    );
}

/// Cleanup row — **normal apply**: the lock is lazy-pruned at the first
/// scheduler hand-off whose `enqueue_tick` passes `apply_at` (`A`).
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
