//! GH #169 — transport-mode routing-stranding regression coverage.
//!
//! A demand's PULL-vs-PUSH lane is frozen at demand-gen time from the
//! demander's instantaneous free-drone count. A drone-owning demander
//! whose drones are all in-flight would, if it generated a demand,
//! snapshot `0` free drones and land in the scheduler's PUSH bucket —
//! and against a non-push supplier that demand never matches, stranding
//! behind a held incoming reservation that blocks PULL re-gen until it
//! AgedOuts ~100 ticks later. So `process_station_demand_requests` skips
//! the 0-free-drone demand of a drone-owning demander and lets the next
//! drone-return wake re-gen it as PULL.
//!
//! These scenarios pin the behaviors that skip must exhibit (design §8):
//! 1. drone-owning demander with a free drone ⇒ generates a PULL flight;
//! 2. pure-PUSH demander (0 configured drones) ⇒ `owns_drones == false`,
//!    so it never takes the skip; generates iff a supplier exists;
//! 3. the saturated regime the seed-once parity goldens never reach: a
//!    drone-owning demander driven to 0-free with live demand does not
//!    accumulate never-matched (flightless) AgedOuts and sustains PULL
//!    throughput (the drone-return wake itself is pinned by the
//!    `saturated_pull_recovery` parity scenarios, whose wake_traj is
//!    sensitive to it).

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::{SegmentMutationBatch, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{FlightDirection, GlobalPosition, WorldCoords};
use factory_types::{ItemType, SegmentId, StationId, StationSlotId};

use crate::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_push_supplier_segment, build_drone_supplier_segment,
    build_drone_zero_drone_demander_segment,
};

const ITEM: ItemType = 1;

/// One non-push supplier (segment 0, seeded with `ITEM`) + one
/// drone-owning demander (segment 1, `demander_drones` local drones),
/// single drone network, single world. Returns the universe, the spatial
/// sim, and the supplier/demander segment ids.
fn build_pull_pair(demander_drones: u16) -> (Universe, SpatialSim, SegmentId, SegmentId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 5_000);
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 5_000);
    let drone_net = spatial.add_drone_network();

    let supplier = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        sup_node,
        sup_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        100,
        TEST_CFG,
    );
    let demander = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        dem_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        demander_drones,
        TEST_CFG,
    );
    (universe, spatial, supplier, demander)
}

/// Gate (design §8, case b): a drone-owning demander with a free drone
/// generates a PULL flight — the skip is NOT taken when `can_pull`.
#[test]
fn drone_owning_demander_with_free_drone_generates_pull() {
    let (mut universe, mut spatial, _sup, _dem) = build_pull_pair(2);

    let mut first_flight = None;
    for _ in 0..120 {
        let outputs = spatial.tick(&mut universe);
        if let Some(f) = outputs.flights.first() {
            first_flight = Some(*f);
            break;
        }
    }

    let flight = first_flight
        .expect("a drone-owning demander with free drones must dispatch a flight within 120 ticks");
    assert_eq!(
        flight.direction,
        FlightDirection::Pull,
        "a drone-owning demander pulling from a non-push supplier must dispatch PULL",
    );
}

/// Gate (design §8, case c): a pure-PUSH demander (0 configured drones)
/// has `owns_drones == false`, so it never takes the skip. It is served by
/// a PUSH-enabled supplier, and gets nothing when no supplier exists — the
/// `owns_drones == false` path the skip must leave alone.
#[test]
fn pure_push_demander_generates_iff_supplier_exists() {
    // With a PUSH-enabled supplier: a PUSH flight is dispatched.
    {
        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(WorldCoords::default());
        let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 5_000);
        let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 5_000);
        let drone_net = spatial.add_drone_network();
        build_drone_push_supplier_segment(
            &mut spatial,
            &mut universe,
            world,
            SegmentId::new(0, 0),
            sup_node,
            sup_net,
            drone_net,
            ITEM,
            GlobalPosition::at_origin(0, 0),
            50,
            TEST_CFG,
        );
        build_drone_zero_drone_demander_segment(
            &mut spatial,
            &mut universe,
            world,
            SegmentId::new(1, 0),
            dem_net,
            drone_net,
            ITEM,
            GlobalPosition::at_origin(80, 0),
            TEST_CFG,
        );

        let mut push_flight = None;
        for _ in 0..150 {
            let outputs = spatial.tick(&mut universe);
            if let Some(f) = outputs.flights.first() {
                push_flight = Some(*f);
                break;
            }
        }
        let flight = push_flight
            .expect("a pure-PUSH demander with a PUSH supplier must still be served (PUSH)");
        assert_eq!(
            flight.direction,
            FlightDirection::Push,
            "pure-PUSH demander must be served by a supplier-dispatched PUSH flight",
        );
    }

    // With no supplier at all: nothing is dispatched (the no-supplier gate
    // short-circuits; the skip cannot manufacture a flight).
    {
        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(WorldCoords::default());
        let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 5_000);
        let drone_net = spatial.add_drone_network();
        build_drone_zero_drone_demander_segment(
            &mut spatial,
            &mut universe,
            world,
            SegmentId::new(0, 0),
            dem_net,
            drone_net,
            ITEM,
            GlobalPosition::at_origin(80, 0),
            TEST_CFG,
        );

        let mut total_flights = 0usize;
        for _ in 0..60 {
            let outputs = spatial.tick(&mut universe);
            total_flights += outputs.flights.len();
        }
        assert_eq!(
            total_flights, 0,
            "a pure-PUSH demander with no supplier must dispatch nothing",
        );
    }
}

/// Saturated regime (design §8, case a): a single-drone demander driven to
/// 0-free with live demand. The one drone reaches 0 free the instant it
/// dispatches, and sustained drain keeps demand actionable while it is out,
/// so demand-gen takes the `skip_for_pull_recovery` branch and re-gens as
/// PULL on each drone-return wake.
///
/// Asserts: (a) the demander genuinely reached 0-free with the drone out
/// (non-vacuous — `active_flights == 1` observed); (b) sustained PULL
/// throughput with a PULL re-gen after the first flight's return; (c)
/// successful PULL flights dominate never-matched (flightless) AgedOut
/// cancels (the stranding guard).
///
/// The drone-return wake that re-gens the skipped demand is pinned by the
/// `saturated_pull_recovery` parity scenarios (their wake_traj diverges if
/// it is missed or mistimed); this test's demander has a timed-retry
/// backstop, so its behavior alone cannot isolate that single wake — hence
/// the wake oracle lives in the parity harness, not here.
#[test]
fn saturated_demander_recovers_via_pull_without_stranding() {
    let (mut universe, mut spatial, supplier, demander) = build_pull_pair(1);

    const REBALANCE_EVERY: u32 = 32;
    const WARMUP: u32 = 50;
    const MEASURE: u32 = 600;

    let refill_supplier = |u: &mut Universe, s: &mut SpatialSim| {
        let mut b = SegmentMutationBatch::new();
        b.station_slot_add_items(StationId::new(0), StationSlotId(0), 100);
        s.commit_segment_batch_paired(u, supplier, b)
            .expect("supplier segment present")
            .expect("supplier refill commits");
    };
    let drain_demander = |u: &mut Universe, s: &mut SpatialSim| {
        let mut b = SegmentMutationBatch::new();
        b.station_slot_remove_items(StationId::new(0), StationSlotId(0), 40);
        s.commit_segment_batch_paired(u, demander, b)
            .expect("demander segment present")
            .expect("demander drain commits");
    };

    // Warm up so a steady cycle is established before measuring.
    for t in 0..WARMUP {
        refill_supplier(&mut universe, &mut spatial);
        if t % REBALANCE_EVERY == 0 {
            drain_demander(&mut universe, &mut spatial);
        }
        let _ = spatial.tick(&mut universe);
    }

    let mut max_active = 0usize;
    let mut total_flights = 0usize;
    let mut flightless_cancels = 0usize;
    // return_tick of the first measured PULL flight.
    let mut first_return: Option<u32> = None;
    // Did a flight dispatch at/after the first flight's return_tick?
    let mut regen_after_return = false;

    for t in 0..MEASURE {
        refill_supplier(&mut universe, &mut spatial);
        if t % REBALANCE_EVERY == 0 {
            drain_demander(&mut universe, &mut spatial);
        }
        let outputs = spatial.tick(&mut universe);

        for f in &outputs.flights {
            assert_eq!(
                f.direction,
                FlightDirection::Pull,
                "every flight in a non-push-supplier topology must be PULL",
            );
            total_flights += 1;
            match first_return {
                None => first_return = Some(f.return_tick),
                Some(return_tick) => {
                    if f.dispatch_tick >= return_tick {
                        regen_after_return = true;
                    }
                }
            }
        }

        flightless_cancels += outputs
            .demand_expirations
            .iter()
            .filter(|c| c.flight.is_none())
            .count();

        max_active = max_active.max(spatial.active_flights().count());
    }

    // (a) Non-vacuous: the single drone was actually saturated (0 free) at
    // some point — the condition `skip_for_pull_recovery` keys on. Without
    // it the skip branch would never be exercised.
    assert!(
        max_active >= 1,
        "demander never reached 0 free drones — scenario degenerate, the \
         skip branch was never exercised",
    );

    // (b) Throughput is sustained: the demander keeps cycling its one drone
    // via PULL re-gen rather than dispatching once and stalling.
    assert!(
        total_flights >= 5,
        "expected sustained PULL throughput, got only {total_flights} flights",
    );
    assert!(
        regen_after_return,
        "no flight re-dispatched at/after the first flight's return — \
         the drone-return PULL re-gen did not happen",
    );

    // (c) The core stranding guard: successful PULL flights dominate
    // never-matched (flightless) AgedOut cancels. A drone-owning demander
    // that froze a 0-free-drone PUSH demand against a non-push supplier
    // (instead of skipping for PULL recovery) would strand on most
    // round-trips, making flightless cancels roughly equal flights; the
    // skip leaves only the rare irreducible PULL/supplier-timing residual.
    assert!(
        flightless_cancels * 2 <= total_flights,
        "stranding not controlled (GH #169): {flightless_cancels} flightless \
         AgedOut cancels vs {total_flights} successful PULL flights — a \
         0-free-drone demander is freezing doomed PUSH demands instead of \
         skipping for PULL recovery",
    );
}
