//! Integration tests for GH #202 P0: drone cargo resilience to a mid-flight
//! station **removal** (the deferred half of #200, which handled re-type).
//! Split by whether the drone's home survives:
//!
//! * **`Converted` PUSH + cargo aboard → CARRY HOME**: the far demander was
//!   removed but the owner/supplier survives, so the drone carries the cargo
//!   back and re-deposits it at the supplier slot it came from (reusing #200's
//!   `BouncedRedeposit`). Conserved; no `CargoDropped`. [P0, this file]
//! * **`OwnerKilled*` (home gone) → drop + observational `CargoDropped`** is
//!   the notify half [P1/P2].
//!
//! Unlike `cargo_bounce.rs` (which injects flights via `enqueue_flight_events`
//! for the demander-RETYPE path), these drive the FULL dispatch + real
//! station-removal pipeline, so `cleanup_drone_network_for_removed_station`
//! walks the network's live `FlightArrays` and emits real cleanup ops.
//!
//! The **cargo-aboard gate** is the load-bearing distinction: a PUSH flight is
//! `Outbound` from creation but only picks up at `dispatch_tick`, so a removal
//! that hits a `Converted` PUSH flight **before** pickup (B′) must NOT carry
//! anything home (that would deposit `qty` the supplier never withdrew =
//! duplication — the round-1 BLOCKING). `converted_push_pre_pickup_does_not_duplicate`
//! is that regression guard.

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::{SegmentMutationBatch, Universe};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{ItemType, SegmentId, StationId, StationSlotId};

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_push_supplier_segment, build_drone_supplier_segment,
    build_drone_zero_drone_demander_segment,
};

const ITEM: ItemType = 1;

/// Slot `item_count` for a station (0 if absent/tombstoned).
fn slot_count(universe: &Universe, seg: SegmentId, station: StationId, slot: StationSlotId) -> u16 {
    let seg_arc = universe.segment(seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station)
        .map(|s| s.item_count_unchecked(slot.0 as usize))
        .unwrap_or(0)
}

/// Tick until a flight is broadcast (within `max_ticks`); return it. The PUSH
/// supplier / drone-owning demander helpers dispatch within a few dozen ticks.
fn dispatch_one_flight(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    max_ticks: u32,
) -> FlightInfo {
    for _ in 0..max_ticks {
        let outputs = spatial.tick(universe);
        if let Some(f) = outputs.flights.first() {
            return *f;
        }
    }
    panic!("no flight dispatched within {max_ticks} ticks");
}

/// Remove station-0 from `seg` via the real paired segment-mutation pipeline
/// (drives `consume_structural` → `cleanup_drone_network_for_removed_station`).
fn remove_station0(universe: &mut Universe, spatial: &mut SpatialSim, seg: SegmentId) {
    let mut batch = SegmentMutationBatch::new();
    batch.remove_station(StationId::new(0));
    spatial
        .commit_segment_batch_paired(universe, seg, batch)
        .expect("segment present")
        .expect("station removal commits");
}

/// Build a PUSH supplier (owner, `items` seeded, 2 local drones) + a
/// zero-drone demander on one network, returning `(universe, spatial,
/// supplier_seg, demander_seg)`. The supplier's supply slot is fed only by the
/// seed (the helper's source factory feeds storage, NOT the station slot), so
/// the slot count is **static** apart from the flight's own withdraw/redeposit
/// — clean conservation assertions.
fn build_push_pair(items: u16) -> (Universe, SpatialSim, SegmentId, SegmentId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 5_000);
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 5_000);
    let drone_net = spatial.add_drone_network();
    let supplier = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        sup_node,
        sup_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        items,
        TEST_CFG,
    );
    let demander = build_drone_zero_drone_demander_segment(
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
    (universe, spatial, supplier, demander)
}

/// **B — `Converted` PUSH carries cargo home.** A PUSH flight picks up at the
/// supplier; the far demander is then removed while the drone is mid-flight
/// (cargo aboard). The owner/supplier survives, so the cargo rides home and is
/// re-deposited at the supplier slot. Total conserved; no `CargoDropped`.
#[test]
fn converted_push_carries_cargo_home_to_supplier() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let supplier_station = StationId::new(0);

    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Push);
    let qty = flight.quantity;
    let src_slot = flight.src_slot;
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50,
        "supplier supply slot is static until the withdraw fires",
    );

    // Tick PAST dispatch_tick so the withdraw fires (cargo aboard) but stop
    // before delivery so the deposit is still pending.
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() < flight.dst_arrival_tick,
        "fixture: picked up but not yet delivered (deposit still pending)",
    );
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50 - qty,
        "the withdraw debited the supplier — cargo is aboard",
    );

    // Remove the far demander → Converted PUSH → carry-home enqueued at the
    // cleanup. The drain tick surfaces the broadcast op.
    remove_station0(&mut universe, &mut spatial, demander_seg);
    spatial.tick(&mut universe);
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(
        redirects.len(),
        1,
        "exactly one carry-home redirect emitted"
    );
    let op = redirects[0];
    assert_eq!(op.origin_seg, supplier_seg, "redirect targets the supplier");
    assert_eq!(op.station, supplier_station);
    assert_eq!(
        op.slot, src_slot,
        "back into the slot it was withdrawn from"
    );
    assert_eq!(op.item, ITEM);
    assert_eq!(op.qty, qty);
    assert_eq!(op.correlation, flight.request_id);
    assert!(
        spatial.take_cargo_dropped().is_empty(),
        "carry-home is recovery, not a drop — no CargoDropped",
    );

    // Tick past the redirect's apply tick: the cargo lands back at the
    // supplier slot (conserved).
    while universe.current_tick() <= op.at_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50,
        "the cargo rode home — supplier back to its pre-flight stock (conserved)",
    );
}

/// **B′ — pre-pickup `Converted` PUSH must NOT carry home (the round-1
/// BLOCKING regression guard).** The far demander is removed at the withdraw's
/// own tick, so at the cleanup the withdraw is still **pending** — the cargo is
/// not aboard yet. The cargo-aboard gate (`pending deposit ∧ ¬pending
/// withdraw`) must decline: carrying home off the *disposition alone* would let
/// the (subsequently-firing) withdraw + a phantom redeposit duplicate `qty`.
///
/// The honest outcome under `drone_pipeline_delay = 1`: the gate declines (no
/// `BouncedRedeposit`); the withdraw then fires one tick later (pickup), and
/// the cargo follows the **pre-existing deferred-loss** path (the deposit
/// ABA-skips at the removed demander) — it is NOT recovered, but critically NOT
/// duplicated. A disposition-keyed *buggy* gate would instead emit a redirect
/// and the supplier would read its full seed (50) again; the correct gate
/// leaves it at `50 − qty`. That divergence (no redirect, `50 − qty`) is the
/// guard.
#[test]
fn converted_push_pre_pickup_does_not_duplicate() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let supplier_station = StationId::new(0);

    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Push);
    let qty = flight.quantity;
    // Pre-pickup at the cleanup: the withdraw fires at dispatch_tick, which the
    // removal (committed before this tick's wave) precedes.
    assert!(
        universe.current_tick() <= flight.dispatch_tick,
        "fixture: removal must reach cleanup before the withdraw fires",
    );
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, flight.src_slot),
        50,
        "fixture: supplier not yet debited (no pickup)",
    );

    // Remove the far demander → Converted PUSH, but cargo NOT aboard at cleanup.
    remove_station0(&mut universe, &mut spatial, demander_seg);

    // No carry-home redirect EVER appears (the gate declined on the pending
    // withdraw — a disposition-keyed gate would wrongly emit one here).
    for _ in 0..(flight.return_tick - universe.current_tick() + 5) {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_bounced_redeposits().is_empty(),
            "B′: pre-pickup Converted PUSH carries NOTHING home (cargo not aboard)",
        );
        assert!(
            spatial.take_cargo_dropped().is_empty(),
            "B′: P0 is recovery-only — no drop notification here",
        );
    }
    // The withdraw fired (pickup) but no phantom redeposit returned it: the
    // supplier reads `50 − qty`, NOT its full seed. No duplication.
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, flight.src_slot),
        50 - qty,
        "B′: no carry-home → supplier reads 50−qty (cargo lost, NOT duplicated to 50)",
    );
}

/// Save-in-window: the carry-home redirect rides the **core**
/// `effect_apply_queue` save, so a save/restore taken AFTER the cleanup
/// enqueued it but BEFORE the return must still land the cargo home (mirror of
/// `cargo_bounce.rs::push_redirect_survives_save_restore_in_window`).
#[test]
fn converted_push_carry_home_save_restore_in_window() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let supplier_station = StationId::new(0);

    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    let qty = flight.quantity;
    let src_slot = flight.src_slot;
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    remove_station0(&mut universe, &mut spatial, demander_seg);
    spatial.tick(&mut universe);
    let op = spatial.take_bounced_redeposits()[0];
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50 - qty,
        "fixture: redirect pending (not yet applied)",
    );

    // SAVE in the carry-home window, then RESTORE into a fresh paired sim.
    let bytes = spatial.to_save_bytes(&universe).expect("save");
    let (mut universe, mut spatial) = SpatialSim::from_save_bytes(&bytes).expect("restore");

    // The saved redirect still fires on the restored sim.
    while universe.current_tick() <= op.at_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50,
        "the redirect survived the save and landed home (conserved across restore)",
    );
}

/// **F — `Converted` PULL is a no-op (no carry-home, no phantom).** A PULL
/// flight (the demander owns the drone) is dispatched; the far supplier is
/// removed BEFORE pickup. PULL `Converted` carries no cargo (nothing was
/// picked up), and its home deposit — which targets the *alive* demander —
/// must be SWEPT (the direction-keyed `[Withdraw, Deposit]` mask), else it
/// would deliver phantom cargo. Assert: no `BouncedRedeposit`, no
/// `CargoDropped`, and the demander home slot never receives phantom items.
#[test]
fn converted_pull_no_cargo_noop() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 5_000);
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 5_000);
    let drone_net = spatial.add_drone_network();
    let supplier_seg = build_drone_supplier_segment(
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
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        dem_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        1,
        TEST_CFG,
    );

    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(
        flight.direction,
        FlightDirection::Pull,
        "demander owns the drone → PULL"
    );
    // PULL picks up at the FAR supplier (dst) at dst_arrival_tick; remove it
    // before then so the flight is Converted, pre-pickup.
    assert!(
        universe.current_tick() < flight.dst_arrival_tick,
        "fixture: removal precedes the far-supplier pickup",
    );
    remove_station0(&mut universe, &mut spatial, supplier_seg);

    // Drive past where the home deposit would have fired (return_tick): the
    // PULL Converted sweep must have removed it (no phantom), and nothing is
    // carried home or dropped.
    let demander_station = StationId::new(0);
    while universe.current_tick() <= flight.return_tick + 2 {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_bounced_redeposits().is_empty(),
            "PULL Converted carries nothing home",
        );
        assert!(
            spatial.take_cargo_dropped().is_empty(),
            "PULL Converted (pre-pickup) loses nothing — no drop",
        );
    }
    assert_eq!(
        slot_count(&universe, demander_seg, demander_station, flight.dst_slot),
        0,
        "the home deposit was swept — no phantom cargo at the demander",
    );
}
