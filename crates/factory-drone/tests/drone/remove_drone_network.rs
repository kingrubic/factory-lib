//! Drone-flight-level integration tests for `RemoveDroneNetwork` (GH #145 —
//! the demand-expiry sweep + drop recipe), driven at the `SpatialSim` level so
//! the demand-expiry sweep, the class-2 enqueue suppression, and the
//! in-flight-completes-untouched claim are exercised against a REAL scheduled
//! flight (not a synthetic wire injection).
//!
//! Covers:
//! * an in-flight flight completes untouched across a network remove
//!   (cargo lands, the render row survives the drop and self-cleans);
//! * the scheduler-pipeline straddle: a flight decided at T−1 (sitting in
//!   `pending_outputs`) is suppressed at the T enqueue by the class-2 sweep's
//!   `target_never_enqueued` cancel, which also releases the demander
//!   (non-vacuous — the neuter note below);
//! * the dangling-station steady state: stations citing the removed
//!   network keep the sim live across many ticks; a re-add revives scheduling.
//!
//! The `active_flights`-registry-not-scrubbed invariant is exercised here by
//! the in-flight case (a still-flying row survives the drop and is read by the
//! render path) and structurally by the registry's unique-correlation key; the
//! bounce-react direct-lookup path stays covered by the existing
//! `withdraw_bounce` / `cargo_bounce` suites.

use factory_drone::SpatialSim;
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, Power, PowerNetworkRef, SegmentId, SlotBankId, SlotBankRef, SlotId,
    SlotLimitConfigId, Ticks, WorldId,
};

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;

use super::super::common::{
    ITEM_A, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_push_supplier_segment, slot_add_items_via_queue,
};

/// Passive generator wattage — ample so trip energy never throttles the cycle.
const POWER_GEN: Power = 50_000;

/// The single-world PUSH scenario's shared handles, so a test can add fresh
/// stations / top up supply after a network remove + re-add.
struct PushScenario {
    universe: Universe,
    spatial: SpatialSim,
    world: WorldId,
    net: PowerNetworkRef,
    cfg: SlotLimitConfigId,
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    drone_net: DroneNetworkId,
}

/// A single-world PUSH network: supplier S (drones + push-enabled, `src`) at the
/// origin, demander D (zero drones — forces PUSH) 50 units away.
fn setup_push_network() -> PushScenario {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (node, net) = add_power_network_in(&mut universe, world, POWER_GEN);
    let drone_net = spatial.add_drone_network();

    let supplier_seg = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        node,
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        50, // initial items so it can push immediately
        cfg,
    );
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        0, // zero drones ⇒ deterministic PUSH (the supplier dispatches)
        cfg,
    );
    PushScenario {
        universe,
        spatial,
        world,
        net,
        cfg,
        supplier_seg,
        demander_seg,
        drone_net,
    }
}

fn demander_item_count(universe: &Universe, seg: SegmentId) -> u16 {
    universe
        .segment(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_state_item_count(0, 0)
        .unwrap_or(0)
}

/// An in-flight (already-emitted) flight completes untouched across a
/// `RemoveDroneNetwork`: its pre-enqueued segment-side legs fire on the
/// surviving segments, the cargo lands at the demander, and nothing panics. The
/// network object (and its scheduler-only rows) vanishes at the drop; the
/// render `active_flights` row is deliberately retained and self-cleans.
#[test]
fn in_flight_flight_completes_untouched_across_remove() {
    let PushScenario {
        mut universe,
        mut spatial,
        demander_seg,
        drone_net,
        ..
    } = setup_push_network();

    // Drive until a flight is mid-Outbound (dispatched, not yet arrived).
    let flight = run_until_mid_flight(&mut universe, &mut spatial, 80);
    let arrival = flight.dst_arrival_tick;
    let return_tick = flight.return_tick;
    let before = demander_item_count(&universe, demander_seg);

    // Remove the network mid-flight. The in-flight legs are already on the
    // segments; the drop only removes the network object.
    spatial.remove_drone_network(&universe, drone_net);
    assert_eq!(spatial.drone_network_count(), 0, "network dropped");
    // The still-flying render row is NOT scrubbed.
    assert!(
        spatial.flight(flight.request_id).is_some(),
        "the in-flight render row survives the structural drop",
    );

    // Tick past arrival + return + render margin: the cargo lands and the row
    // self-cleans — no panic, no stall.
    while universe.current_tick() <= return_tick + 8 {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() > arrival,
        "sanity: we ran past the delivery",
    );
    assert!(
        demander_item_count(&universe, demander_seg) > before,
        "cargo landed at the demander despite the mid-flight network removal",
    );
    assert!(
        spatial.flight(flight.request_id).is_none(),
        "the completed flight's render row auto-cleaned after return + margin",
    );
}

/// The scheduler-pipeline straddle regression (**non-vacuous**): a flight
/// decided at T−1 sits in `pending_outputs`; `RemoveDroneNetwork` applies in
/// the decide→enqueue window; the class-2 sweep flags a `target_never_enqueued`
/// cancel that the T enqueue uses to SUPPRESS the flight (it never ships) while
/// releasing the demander's reservation on both peers.
///
/// Neuter: without the class-2 `pending_outputs` sweep the flight would enqueue
/// against the freed network id — `outputs.flights` would be non-empty and the
/// demander's reservation would leak. The `flights.is_empty()` +
/// reservation-released assertions below fail under that neuter.
#[test]
fn decided_flight_suppressed_and_reservation_released_on_remove() {
    // Probe an identical run to learn the enqueue tick, then replay to one tick
    // short of it so `pending_outputs` holds the decided-but-unenqueued flight.
    let enqueue_tick = {
        let mut probe = setup_push_network();
        run_until_first_flight_tick(&mut probe.universe, &mut probe.spatial, 80)
    };

    let PushScenario {
        mut universe,
        mut spatial,
        demander_seg,
        drone_net,
        ..
    } = setup_push_network();
    for _ in 0..enqueue_tick {
        spatial.tick(&mut universe);
    }
    // The demand is reserved on the demander; the flight is decided (in
    // pending_outputs) but not yet enqueued.
    assert!(
        demander_reserved(&spatial, demander_seg) > 0,
        "the pending demand holds a reservation in the decide→enqueue window",
    );

    // Remove the network in the window: the class-2 sweep flags the decided
    // flight's cancel.
    spatial.remove_drone_network(&universe, drone_net);

    // The enqueue tick: the flight is suppressed (never ships) and exactly one
    // flagged cancel owns the decided flight's demander release.
    let outputs = spatial.tick(&mut universe);
    assert!(
        outputs.flights.is_empty(),
        "the decided flight is suppressed — it must never ship after the network is removed",
    );
    let flagged: Vec<_> = outputs
        .demand_expirations
        .iter()
        .filter(|c| c.target_never_enqueued)
        .collect();
    assert_eq!(
        flagged.len(),
        1,
        "exactly one target_never_enqueued cancel for the straddling flight",
    );
    let straddling = flagged[0].correlation;
    let apply_at = flagged[0].apply_at_tick;
    assert!(
        pending_correlations(&spatial, demander_seg).contains(&straddling),
        "the straddling flight's demand is still reserved before its cancel applies",
    );

    // Run past the cancel's apply tick: the straddling flight's demander
    // reservation releases on this peer, and nothing panics / stalls. (Other
    // standing demands are untouched — this cancel owns only its correlation.)
    while universe.current_tick() <= apply_at + 2 {
        spatial.tick(&mut universe);
    }
    assert!(
        !pending_correlations(&spatial, demander_seg).contains(&straddling),
        "the flagged cancel released the straddling flight's reservation (no leak)",
    );
}

/// The dangling-station steady state: after `RemoveDroneNetwork` the
/// supplier/demander stations survive citing the freed network id. Their future
/// demands bin to a non-existent network and drop each scheduler pass; the sim
/// keeps ticking with no panic/stall across many ticks. A re-add re-mints the
/// freed id (bumped generation) and revives scheduling — proven with a FRESH
/// demander added after the re-add (clean reservation history), which receives
/// cargo from the topped-up supplier.
#[test]
fn dangling_stations_keep_sim_live_and_readd_revives() {
    let PushScenario {
        mut universe,
        mut spatial,
        world,
        net,
        cfg,
        supplier_seg,
        demander_seg,
        drone_net,
    } = setup_push_network();
    // Reach steady state (at least one delivery cycle drains the supplier).
    for _ in 0..80 {
        spatial.tick(&mut universe);
    }
    let delivered_d1 = demander_item_count(&universe, demander_seg);
    assert!(
        delivered_d1 > 0,
        "the first demander received cargo pre-remove"
    );

    spatial.remove_drone_network(&universe, drone_net);
    assert_eq!(spatial.drone_network_count(), 0);
    // Stations survive the drop — they cite the now-freed network id.
    assert!(
        universe.segment(supplier_seg).is_some() && universe.segment(demander_seg).is_some(),
        "stations citing the removed network survive (dangling deferred refs)",
    );

    // Many ticks with a dangling network reference: no panic, no stall. Demands
    // bin to a non-existent network and drop at each scheduler pass.
    for _ in 0..80 {
        spatial.tick(&mut universe);
    }

    // Re-add a network → re-mints the freed lowest id with a bumped generation.
    let readded = spatial.add_drone_network();
    assert_eq!(readded, drone_net, "re-add re-mints the freed lowest id");
    assert_eq!(
        spatial.drone_network_generations(),
        &[1],
        "generation bumped on reuse (the wire-ABA gate)",
    );

    // Revive proof: top up the supplier and add a FRESH demander (clean
    // reservation history) on the re-added network. Scheduling revives — the
    // fresh demander receives cargo.
    slot_add_items_via_queue(
        &mut universe,
        SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        SlotId(0),
        100,
    );
    let fresh_demander = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(2, 0),
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(30, 0),
        0,
        cfg,
    );
    for _ in 0..120 {
        spatial.tick(&mut universe);
    }
    assert!(
        demander_item_count(&universe, fresh_demander) > 0,
        "re-adding the network revived scheduling — the fresh demander received cargo",
    );
}

// --- local drivers -------------------------------------------------------

/// Ticks until exactly one active flight exists and is mid-Outbound
/// (`dispatch_tick < now < dst_arrival_tick`); returns its `FlightInfo`.
fn run_until_mid_flight(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    cap: Ticks,
) -> factory_drone::FlightInfo {
    for _ in 0..cap {
        spatial.tick(universe);
        let active: Vec<_> = spatial.active_flights().collect();
        if active.len() == 1 {
            let af = active[0];
            if universe.current_tick() > af.flight.dispatch_tick
                && universe.current_tick() < af.flight.dst_arrival_tick
            {
                return af.flight;
            }
        }
    }
    panic!("no mid-Outbound flight within {cap} ticks");
}

/// Ticks until `tick()` returns a non-empty flight set; returns the tick index
/// at which that enqueue happened (= the number of `tick()` calls before it).
fn run_until_first_flight_tick(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    cap: Ticks,
) -> Ticks {
    for _ in 0..cap {
        let enqueue_tick = universe.current_tick();
        if !spatial.tick(universe).flights.is_empty() {
            return enqueue_tick;
        }
    }
    panic!("no flight enqueued within {cap} ticks");
}

/// Total pending-request reservation on the demander (sum of reserved
/// quantities).
fn demander_reserved(spatial: &SpatialSim, segment: SegmentId) -> u16 {
    spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .values()
        .map(|pr| pr.reserved_quantity)
        .sum()
}

/// The demander segment's pending-request correlations (keys).
fn pending_correlations(spatial: &SpatialSim, segment: SegmentId) -> Vec<factory_types::RequestId> {
    spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .keys()
        .copied()
        .collect()
}

/// Post-remove dangling-reference steady state across the full
/// reservation-timeout horizon: demand-gen's network-liveness gate (the
/// `network_config_ids` occupancy — dropped by the remove in lockstep) stops
/// fresh demand emission, and the sweep's queued-demand wire cancels release
/// the in-window reservations, so nothing sits out the
/// `DEMAND_REQUEST_TIMEOUT` safety net. Without the gate, the demander keeps
/// matching its (scatter-repopulated) supplier sub-cache each retry,
/// reserving slot space for demands that drop unanswered at the scheduler's
/// per-network binning — and the safety net's message-loss `debug_assert!`
/// aborts this test at the deadline (release builds: a stalled demander per
/// leaked reservation instead).
#[test]
fn remove_gates_demand_gen_no_reservation_leak_past_timeout() {
    let PushScenario {
        mut universe,
        mut spatial,
        demander_seg,
        drone_net,
        ..
    } = setup_push_network();
    // Drive to the FIRST demand emission and stop there — the demand message
    // is still QUEUED on the demander segment (emitted by demand-gen, not yet
    // collected): the class the sweep's queued-demand cancels exist for.
    // Demand-gen only emits once the supplier sub-cache is populated (the
    // first capacity broadcast), so a non-empty queue also proves the cache
    // arrangement.
    let mut windowed = Vec::new();
    for _ in 0..40 {
        spatial.tick(&mut universe);
        windowed = spatial
            .segment_spatial(demander_seg)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            .queued_demand_requests_for_network(drone_net);
        if !windowed.is_empty() {
            break;
        }
    }
    assert!(
        !windowed.is_empty(),
        "arrangement: a demand sitting in the segment queue (pre-collect)",
    );
    assert!(
        spatial
            .segment_spatial(demander_seg)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            .supplier_cache(drone_net)
            .is_some(),
        "arrangement: the demander's supplier sub-cache is populated pre-remove",
    );

    spatial.remove_drone_network(&universe, drone_net);

    // The queued in-window demands' reservations release via their sweep
    // cancels at + drone_pipeline_delay — long before the safety net.
    for _ in 0..(spatial.drone_pipeline_delay() + 3) {
        spatial.tick(&mut universe);
    }
    for (correlation, _) in &windowed {
        assert!(
            !pending_correlations(&spatial, demander_seg).contains(correlation),
            "a queued in-window demand's reservation released via its sweep cancel",
        );
    }

    // Run past the reservation safety-net horizon: no leaked reservation may
    // reach its deadline (the safety net's debug_assert would abort here), and
    // the ledger ends empty.
    let horizon = factory_drone::DEMAND_REQUEST_TIMEOUT + 32;
    for _ in 0..horizon {
        spatial.tick(&mut universe);
    }
    assert!(
        pending_correlations(&spatial, demander_seg).is_empty(),
        "no demander reservation survives the remove (nothing leaked toward the safety net)",
    );
}

/// A demand parked NETWORK-side (accepted but unschedulable — the supplier's
/// power foot is dead, so every dispatch energy-gates) releases its demander
/// reservation via the remove's class-1 sweep cancel, well before the
/// segment-side safety net. Pins `expire_all_pending_demands_for_removal`:
/// with the class-1 emission neutered, the reservation persists at the
/// asserted tick (the parked demand's message already left the segment
/// queues, so the queued-message scrub cannot release it).
#[test]
fn parked_demand_reservation_releases_via_class1_sweep() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    // A DEAD power network: the supplier's foot never charges, so dispatches
    // energy-gate forever and the ingested demand parks in `pending_demands`.
    let (node, net) = add_power_network_in(&mut universe, world, 0);
    let drone_net = spatial.add_drone_network();
    let supplier_seg = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        node,
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        50,
        cfg,
    );
    let _ = supplier_seg;
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        0,
        cfg,
    );

    // Drive until the demander reserved AND the demand reached the network's
    // pending set (past the segment queues, so only the class-1 sweep can
    // release it early).
    let mut parked = false;
    for _ in 0..60 {
        spatial.tick(&mut universe);
        if demander_reserved(&spatial, demander_seg) > 0 && network_pending_demands(&spatial) > 0 {
            parked = true;
            break;
        }
    }
    assert!(
        parked,
        "arrangement: a demand parked network-side with a live reservation"
    );

    spatial.remove_drone_network(&universe, drone_net);
    // The class-1 cancel is stamped current + drone_pipeline_delay; run just
    // past its apply. Far earlier than any safety-net horizon.
    for _ in 0..(spatial.drone_pipeline_delay() + 3) {
        spatial.tick(&mut universe);
    }
    assert!(
        pending_correlations(&spatial, demander_seg).is_empty(),
        "the class-1 sweep cancel released the parked demand's reservation",
    );
}

/// Cargo conservation when a station is removed AFTER its network: the
/// station-removal cleanup can no longer read the (dropped) network's flight
/// rows, so it composes the kill/convert cancels from the retained
/// correlation-keyed `active_flights` rows instead. Without that fallback the
/// removed supplier's queued withdraw ABA-skips (no debit) while the paired
/// pre-enqueued deposit still fires at the surviving demander — cargo
/// fabricated from nothing. The fallback's `OwnerKilledOutbound` cancel sweeps
/// the deposit first.
#[test]
fn station_removed_after_network_remove_fabricates_no_cargo() {
    use factory_core::world::mutation::SegmentMutationBatch;

    // A wide decide→pickup window (pipeline delay 20) so the network AND the
    // supplier station can both be removed after the flight is emitted but
    // before its withdraw fires.
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::with_pipeline_delay(20);
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (node, net) = add_power_network_in(&mut universe, world, POWER_GEN);
    let drone_net = spatial.add_drone_network();
    let supplier_seg = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        node,
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        50,
        cfg,
    );
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        net,
        drone_net,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        0,
        cfg,
    );

    // Emit the flight (decided + enqueued; withdraw fires at dispatch_tick =
    // enqueue + 20).
    run_until_first_flight_tick(&mut universe, &mut spatial, 80);
    let flight = spatial
        .active_flights()
        .next()
        .expect("the emitted flight has a registry row")
        .flight;
    assert!(
        factory_types::tick_is_after(flight.dispatch_tick, universe.current_tick()),
        "arrangement: the withdraw has not fired yet (mid decide→pickup window)",
    );
    let before = demander_item_count(&universe, demander_seg);

    // Remove the network, then the supplier station inside the same window.
    spatial.remove_drone_network(&universe, drone_net);
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(SlotBankId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .expect("supplier removal batch accepted")
        .expect("supplier removal applied");

    // Run past the flight's would-be delivery: the fallback's cancel swept the
    // paired deposit, so the demander receives nothing.
    while universe.current_tick() <= flight.dst_arrival_tick + 8 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        demander_item_count(&universe, demander_seg),
        before,
        "no cargo fabricated: the removed supplier's paired deposit was swept, \
         not delivered",
    );
}

/// Total network-side pending (accepted, unscheduled) demands across all
/// networks — arrangement oracle for the parked-demand pin.
fn network_pending_demands(spatial: &SpatialSim) -> usize {
    spatial
        .drone_networks_iter()
        .map(|(_, arc)| arc.lock().unwrap().pending_demand_count())
        .sum()
}
