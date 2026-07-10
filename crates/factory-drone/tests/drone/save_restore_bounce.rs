//! Regression coverage for GH #234 — the in-flight `active_flights` registry
//! must survive a save/restore so a **server** restored mid-flight keeps the
//! bounce-react demander lookup instead of phantom-depositing a straddling
//! flight's cargo.
//!
//! Before the fix, `SpatialSnapshot` never carried `active_flights`, so a
//! restored server held an EMPTY registry while the restored core still held
//! the flight's queued `PortWithdraw`/`PortDeposit`. A mid-flight bounce after
//! restore then couldn't recover the flight:
//! * a **withdraw** bounce hit `react_to_withdraw_bounces`' lookup-miss
//!   `debug_assert!(false)` (panic in debug; the deposit phantom-deposits in
//!   release);
//! * a **deposit** bounce silently took the unknown-flight DROP arm instead of
//!   the #200 carry-home/drop taxonomy.
//!
//! These tests save mid-leg through the `to_save_bytes`/`from_save_bytes` path,
//! then force each bounce on the restored server. They are bidirectional by
//! construction: reverting the `install_active_flights` call in
//! `apply_spatial_snapshot` makes case 2 panic in debug and case 3's carry-home
//! assertion fail.

use factory_core::utils::TombstonedArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_drone::DroneCountChange;
use factory_drone::mutation::{SpatialSegmentOp, StationWireRef, apply_wire_spatial_segment_batch};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode,
};

use super::super::common::{
    ITEM_A, ITEM_B, setup_two_segment_pair, slot_add_items_via_queue, synthetic_flight,
};

// --- local helpers -------------------------------------------------------

/// Slot-0 `item_count` for a station (0 if absent).
fn slot_count(universe: &Universe, seg: SegmentId, station: SlotBankId) -> u16 {
    let seg_arc = universe.segment(seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .slot_banks()
        .slot_bank(station)
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

fn seed_supply(universe: &mut Universe, seg: SegmentId, items: u16) {
    slot_add_items_via_queue(
        universe,
        SlotBankRef::new(seg, SlotBankId::new(0)),
        SlotId(0),
        items,
    );
}

/// Re-type station-0 slot-0 on `seg` via the scheduled paired commit
/// (slot-retypes are scheduled-only; the Scheduled apply-context lets the op
/// through and applies it synchronously).
fn retype_slot0(universe: &mut Universe, spatial: &mut SpatialSim, seg: SegmentId, item: ItemType) {
    let mut batch = SegmentMutationBatch::new();
    batch.set_slot_item_type(SlotBankId::new(0), SlotId(0), Some(item));
    spatial
        .commit_segment_batch_paired_scheduled(universe, seg, batch)
        .unwrap()
        .unwrap();
}

/// Give a station `n` local drones (via the spatial wire op) so a PULL flight —
/// whose owner is the demander — has a drone to dispatch (the demander in
/// `setup_two_segment_pair` is configured with zero local drones).
fn give_station_drones(
    universe: &Universe,
    spatial: &mut SpatialSim,
    seg: SegmentId,
    station: SlotBankId,
    n: u16,
) {
    let generation = universe
        .segment_arc(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(station.idx())
        .unwrap()
        .raw();
    apply_wire_spatial_segment_batch(
        universe,
        spatial,
        seg,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station,
                generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(n),
        }],
    )
    .expect("set station drone count applies");
}

/// A PULL `FlightInfo`: owner/home = demander (`src`), far supplier = `dst`.
/// The supplier withdraw fires at `dispatch + travel` (`dst_arrival_tick`) and
/// the home deposit at `dispatch + 2·travel` (`return_tick`).
fn synthetic_pull_flight(
    demander_seg: SegmentId,
    supplier_seg: SegmentId,
    dispatch_tick: u32,
    travel: u32,
    quantity: u16,
) -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::from_segment(demander_seg, 1),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        dst: SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + travel,
        return_tick: dispatch_tick + 2 * travel,
        // Unpowered NONE stamp: pickup timing / bounce sweep under test.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

fn tick_to(universe: &mut Universe, spatial: &mut SpatialSim, target: u32) {
    while universe.current_tick() < target {
        spatial.tick(universe);
    }
}

// --- case 1: round-trip presence -----------------------------------------

/// A distance-based PULL flight saved mid-leg (pickup in the future) restores
/// with its `active_flights` entry intact — pre-#234 the registry came back
/// empty. The render generation bumps off a fresh sim's 0, proving the projection
/// rebuilds on the install.
#[test]
fn active_flight_survives_save_restore_round_trip() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);
    give_station_drones(&universe, &mut spatial, demander_seg, SlotBankId::new(0), 4);

    let t0 = universe.current_tick();
    let travel = 8; // dst_arrival = t0+9, return = t0+17
    let flight = synthetic_pull_flight(demander_seg, supplier_seg, t0 + 1, travel, 7);
    let correlation = flight.request_id;
    spatial.enqueue_flight_events(&universe, &flight);

    // Mid-leg: drone dispatched (t0+1), far pickup still future (t0+9). Stay under
    // CAPACITY_BROADCAST_INTERVAL (10) so the scheduler adds no competing flight.
    tick_to(&mut universe, &mut spatial, t0 + 4);
    assert!(
        spatial.flight(correlation).is_some(),
        "fixture: the flight is live in the pre-save registry",
    );

    let blob = spatial.to_save_bytes(&universe).expect("save mid-leg");
    let (restored_universe, restored_spatial) =
        SpatialSim::from_save_bytes(&blob).expect("restore from save bytes");

    assert!(
        restored_spatial.flight(correlation).is_some(),
        "the restored server retains the in-flight registry entry (GH #234)",
    );
    assert!(
        restored_spatial.flights_render_generation() > 0,
        "install_active_flights bumped the render generation off a fresh 0 — projection rebuilt",
    );
    // Same tick as the save — the pending far-supplier pickup rides the core queue.
    assert_eq!(restored_universe.current_tick(), t0 + 4);
}

// --- case 2: withdraw-bounce arm (bidirectional by construction) ----------

/// Restore mid-leg, then re-type the supplier before the drone arrives so the
/// PULL withdraw bounces at the far supplier. Post-#234 the restored registry
/// lets `react_to_withdraw_bounces` recover the demander and sweep the paired
/// home deposit — no phantom. Pre-#234 the registry is empty: the react hits its
/// lookup-miss `debug_assert!(false)` (debug panic) and skips the sweep (release
/// phantom-deposits 7 at the demander).
#[test]
fn withdraw_bounce_sweeps_home_deposit_after_restore_no_phantom() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);
    give_station_drones(&universe, &mut spatial, demander_seg, SlotBankId::new(0), 4);

    let supplier_pre = slot_count(&universe, supplier_seg, SlotBankId::new(0));
    let demander_pre = slot_count(&universe, demander_seg, SlotBankId::new(0));
    let total_pre = supplier_pre + demander_pre;

    let t0 = universe.current_tick();
    let travel = 8; // dst_arrival = t0+9, return = t0+17
    let flight = synthetic_pull_flight(demander_seg, supplier_seg, t0 + 1, travel, 7);
    spatial.enqueue_flight_events(&universe, &flight);

    // Save mid-leg (before the far pickup at t0+9), then restore. (No early
    // presence assert: the point is that the withdraw bounce at t0+9 must find
    // the restored flight — pre-#234 it hits `react_to_withdraw_bounces`'
    // lookup-miss `debug_assert!(false)` right here in debug.)
    tick_to(&mut universe, &mut spatial, t0 + 4);
    let blob = spatial.to_save_bytes(&universe).expect("save mid-leg");
    let (mut universe, mut spatial) =
        SpatialSim::from_save_bytes(&blob).expect("restore from save bytes");

    // Re-type the supplier ITEM_A→ITEM_B on the restored server, before arrival:
    // the withdraw will bounce at t0+9.
    retype_slot0(&mut universe, &mut spatial, supplier_seg, ITEM_B);

    // Tick past the home-deposit (return) tick: post-#234 the sweep fired.
    tick_to(&mut universe, &mut spatial, t0 + 17 + 2);

    assert_eq!(
        slot_count(&universe, supplier_seg, SlotBankId::new(0)),
        supplier_pre,
        "supplier stock untouched — cross-item withdraw bounced",
    );
    assert_eq!(
        slot_count(&universe, demander_seg, SlotBankId::new(0)),
        demander_pre,
        "home deposit swept — no phantom cargo (pre-#234 the react skips the sweep → +7)",
    );
    let total_post = slot_count(&universe, supplier_seg, SlotBankId::new(0))
        + slot_count(&universe, demander_seg, SlotBankId::new(0));
    assert_eq!(
        total_post, total_pre,
        "conservation across the restore + bounce"
    );
}

// --- case 3: deposit-bounce arm ------------------------------------------

/// Restore mid-leg, then re-type the DEMANDER before delivery so the PUSH
/// deposit bounces at the far demander. Post-#234 the restored registry routes
/// the bounce through the #200 taxonomy — a carry-home `BouncedRedeposit` to the
/// owner/supplier — NOT the unknown-flight DROP arm. Pre-#234 the empty registry
/// makes the react drop (a `CargoDropped`) and emit no redirect.
#[test]
fn deposit_bounce_carries_home_after_restore_not_unknown_flight() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    slot_add_items_via_queue(
        &mut universe,
        SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        SlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    // PUSH: withdraw at dispatch (t0+1, supplier 50→43), deposit at t0+9, redirect
    // home at return (t0+11).
    let flight = synthetic_flight(supplier_seg, demander_seg, t0 + 1, 8, 200, 7, 1);
    let correlation = flight.request_id;
    spatial.enqueue_flight_events(&universe, &flight);

    // Save AFTER the PUSH withdraw fired (cargo aboard) but before the deposit.
    tick_to(&mut universe, &mut spatial, t0 + 4);
    assert_eq!(
        slot_count(&universe, supplier_seg, SlotBankId::new(0)),
        43,
        "fixture: PUSH withdraw fired at dispatch (50−7), cargo aboard",
    );
    let blob = spatial.to_save_bytes(&universe).expect("save mid-leg");
    let (mut universe, mut spatial) =
        SpatialSim::from_save_bytes(&blob).expect("restore from save bytes");

    // Re-type the demander before delivery → the deposit bounces at t0+9. (No
    // early presence assert: the point is that the deposit bounce must find the
    // restored flight and take the #200 carry-home arm — pre-#234 the empty
    // registry silently routes it to the unknown-flight DROP arm instead.)
    retype_slot0(&mut universe, &mut spatial, demander_seg, ITEM_B);

    // Tick through delivery: the react composes the carry-home redirect.
    tick_to(&mut universe, &mut spatial, t0 + 9 + 1);
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(
        redirects.len(),
        1,
        "one carry-home redirect (pre-#234 the unknown-flight arm drops → 0 redirects)",
    );
    assert_eq!(
        redirects[0].origin_seg, supplier_seg,
        "redirect targets the owner"
    );
    assert_eq!(redirects[0].correlation, correlation);
    assert!(
        spatial.take_cargo_dropped().is_empty(),
        "a PUSH carry-home does not drop (pre-#234 the unknown-flight arm emits CargoDropped)",
    );

    // Tick through the return: the redirect deposit lands home (43→50).
    tick_to(&mut universe, &mut spatial, t0 + 11 + 1);
    assert_eq!(
        slot_count(&universe, supplier_seg, SlotBankId::new(0)),
        50,
        "cargo carried home on the return leg — supplier back to 50 (conserved)",
    );
    assert_eq!(
        slot_count(&universe, demander_seg, SlotBankId::new(0)),
        0,
        "demander never received the cross-item cargo",
    );
}

// --- case 4: the #145 constraint (flight outlives its removed network) ----

/// Remove the flight's owning drone network WHILE it is airborne (the flight
/// outlives its `DroneNetwork`, GH #145), save with the network gone, restore.
/// The self-contained `ActiveFlight` restores with NO network lookup (there is
/// none), and the pre-enqueued deposit still fires: cargo lands and the render
/// row self-cleans. Pre-#234 the restored registry is empty (the row is lost).
#[test]
fn flight_outliving_removed_network_survives_restore_and_completes() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);

    let t0 = universe.current_tick();
    // PUSH: withdraw at dispatch (t0+1), deposit at arrival (t0+7), return t0+9.
    let flight = synthetic_flight(supplier_seg, demander_seg, t0 + 1, 6, 200, 7, 1);
    let correlation = flight.request_id;
    spatial.enqueue_flight_events(&universe, &flight);

    // Mid-leg: withdraw fired, cargo aboard, deposit pending at t0+7.
    tick_to(&mut universe, &mut spatial, t0 + 3);

    // Remove the owning network mid-flight (the flight outlives it).
    spatial.remove_drone_network(&universe, DroneNetworkId(0));
    assert_eq!(spatial.drone_network_count(), 0, "network dropped");
    assert!(
        spatial.flight(correlation).is_some(),
        "the airborne render row is NOT scrubbed by the network removal",
    );

    // Drain the removal's demand-expiry transient so the between-tick snapshot
    // guard is satisfied; the flight stays airborne (arrival at t0+7).
    spatial.tick(&mut universe);

    let blob = spatial
        .to_save_bytes(&universe)
        .expect("save with the network gone");
    let (mut universe, mut spatial) =
        SpatialSim::from_save_bytes(&blob).expect("restore from save bytes");

    assert_eq!(
        spatial.drone_network_count(),
        0,
        "the network stayed gone across the restore",
    );
    assert!(
        spatial.flight(correlation).is_some(),
        "the flight restored from its self-contained ActiveFlight despite the removed \
         network (GH #234 × the #145 constraint)",
    );

    // The pre-enqueued deposit still fires: cargo lands, the row auto-cleans.
    tick_to(&mut universe, &mut spatial, t0 + 9 + 8);
    assert_eq!(
        slot_count(&universe, demander_seg, SlotBankId::new(0)),
        7,
        "cargo landed at the demander despite the removed network",
    );
    assert!(
        spatial.flight(correlation).is_none(),
        "the completed flight's render row auto-cleaned after return + margin",
    );
}
