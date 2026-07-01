//! Integration tests for GH #202: drone cargo resilience to a mid-flight
//! station **removal** (the deferred half of #200, which handled re-type).
//! The matrix invariant — **pickup + owner-alive → recover; pickup +
//! owner-gone → notify; no pickup → no-op**:
//!
//! * **`Converted` PUSH + cargo (will be) aboard → CARRY HOME** (B/B″): the
//!   far demander was removed but the owner/supplier survives, so the drone
//!   carries the cargo back to the supplier slot (reusing #200's
//!   `BouncedRedeposit`). Conserved; no `CargoDropped`.
//! * **`OwnerKilled*` (home gone) + cargo aboard → drop + observational
//!   `CargoDropped`**, all decided at the removal-cleanup gated on the cargo
//!   being genuinely picked up: A (OwnerKilledOutbound PUSH), C
//!   (OwnerKilledReturning PULL) and G (PUSH carry-home/redirect owner removed).
//! * **No pickup → no-op**: B′ (withdraw swept before firing), D/E/F.
//!
//! Unlike `cargo_bounce.rs` (which injects flights via `enqueue_flight_events`
//! for the demander-RETYPE path), these drive the FULL dispatch + real
//! station-removal pipeline, so `cleanup_drone_network_for_removed_station`
//! walks the network's live `FlightArrays` and emits real cleanup ops.
//!
//! The load-bearing distinction is the **pickup**: a PUSH flight is `Outbound`
//! from creation but only withdraws at `dispatch_tick`, so the carry-home gate
//! *predicts* whether the withdraw fires before the `Converted` cancel sweeps
//! it. `converted_push_pickup_boundary_recovers` (B″) pins the predictive
//! recovery, with strict conservation-at-seed as the anti-duplication guard.

use factory_core::logistics::SlotLimitConfig;
use factory_core::world::{SegmentMutationBatch, Universe};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{ItemType, SegmentId, StationId, StationRef, StationSlotId, WorldId};

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_push_supplier_segment, build_drone_supplier_segment,
    build_drone_zero_drone_demander_segment, station_slot_add_items_via_queue,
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

/// **B″ — pickup-boundary `Converted` PUSH RECOVERS (predictive gate).** The
/// far demander is removed at the withdraw's own tick, so at the cleanup the
/// withdraw is still **pending** — but it fires (`dispatch_tick`) *before* the
/// `Converted` cancel would sweep it (`apply_at_tick = cleanup + delay`). The
/// predictive gate (`dispatch_tick < apply_at_tick`) therefore recognizes the
/// pickup WILL happen and carries the cargo home — the owner (supplier) is
/// alive, so recovering beats the pre-#202-review silent loss. Conserved: the
/// withdraw debits `qty` (pickup) and the redirect credits it back; the
/// original deposit ABA-skips at the removed demander. No `CargoDropped`.
///
/// The anti-duplication guard (the round-1 BLOCKING) rides the CONSERVATION
/// assertion: a gate that carried home cargo the supplier never withdrew (a
/// never-enqueued flight — excluded here by the `deposit_pending` half of the
/// gate) would leave the supplier ABOVE its seed. It ends exactly AT its seed.
#[test]
fn converted_push_pickup_boundary_recovers() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let supplier_station = StationId::new(0);

    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Push);
    let qty = flight.quantity;
    let src_slot = flight.src_slot;
    // Pickup-boundary: the withdraw has NOT fired at the cleanup (it fires at
    // dispatch_tick, this tick's wave, after the between-tick removal), but it
    // WILL fire before the cancel sweeps it.
    assert!(
        universe.current_tick() <= flight.dispatch_tick,
        "fixture: removal reaches cleanup before the withdraw fires (B″ window)",
    );
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50,
        "fixture: supplier not yet debited (pickup is imminent, not done)",
    );

    // Remove the far demander → Converted PUSH; the predictive gate recovers it.
    remove_station0(&mut universe, &mut spatial, demander_seg);
    spatial.tick(&mut universe);
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(
        redirects.len(),
        1,
        "B″ recovers: the predictive gate emitted the carry-home redirect",
    );
    let op = redirects[0];
    assert_eq!(op.origin_seg, supplier_seg);
    assert_eq!(op.qty, qty);
    assert_eq!(op.correlation, flight.request_id);
    assert!(
        spatial.take_cargo_dropped().is_empty(),
        "B″ is recovered, not dropped — no CargoDropped",
    );

    // Drive past the redirect: the supplier ends EXACTLY at its seed — the
    // withdraw's debit and the redirect's credit cancel (conserved, no loss,
    // and critically no duplication above 50).
    while universe.current_tick() <= op.at_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        slot_count(&universe, supplier_seg, supplier_station, src_slot),
        50,
        "B″: cargo recovered home — supplier conserved at its seed (no loss, no dup)",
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
/// Build a PULL pair: a far supplier (seeded) + a demander that OWNS one drone
/// (the PULL owner/home), returning `(universe, spatial, supplier_seg,
/// demander_seg)`.
fn build_pull_pair() -> (Universe, SpatialSim, SegmentId, SegmentId) {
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
    (universe, spatial, supplier_seg, demander_seg)
}

#[test]
fn converted_pull_no_cargo_noop() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_pull_pair();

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

/// **C — PULL `OwnerKilledReturning` drops + notifies (P1).** A PULL flight
/// picks up at the far supplier and is flying home when its owner (the
/// demander/home) is removed. The home `PortDeposit` targets the removed owner
/// → ABA-skips (a deterministic drop on both peers) → the server emits an
/// observational `CargoDropped`.
#[test]
fn pull_owner_removed_returning_drops_cargo() {
    let (mut universe, mut spatial, _supplier_seg, demander_seg) = build_pull_pair();
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Pull);
    // Returning: past the far pickup (`dst_arrival_tick`) but before the home
    // delivery (`return_tick`) — cargo aboard, flying home.
    while universe.current_tick() <= flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert!(universe.current_tick() < flight.return_tick);

    remove_station0(&mut universe, &mut spatial, demander_seg);
    spatial.tick(&mut universe); // react drains the P1 CargoDropped
    let drops = spatial.take_cargo_dropped();
    assert_eq!(drops.len(), 1, "C: the lost home delivery is notified");
    assert_eq!(drops[0].correlation, flight.request_id);
    assert_eq!(
        drops[0].station,
        StationRef::new(demander_seg, StationId::new(0))
    );
    assert_eq!(drops[0].qty, flight.quantity);
    assert!(
        spatial.take_bounced_redeposits().is_empty(),
        "PULL carries nothing home",
    );
}

/// **G — PUSH carry-home failure tail drops + notifies (P1).** A `Converted`
/// PUSH carries its cargo home (redirect to the supplier). Before the redirect
/// lands, the supplier (owner) is removed → `OwnerKilledReturning` with the
/// redirect deposit pending at the removed supplier → ABA-skip → `CargoDropped`.
#[test]
fn push_carry_home_owner_removed_in_window_drops() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    // Remove the demander → the carry-home redirect is composed + (next tick)
    // enqueued at the supplier.
    remove_station0(&mut universe, &mut spatial, demander_seg);
    spatial.tick(&mut universe);
    let op = spatial.take_bounced_redeposits()[0];
    assert!(
        universe.current_tick() < op.at_tick,
        "fixture: the redirect is still pending at the supplier",
    );

    // Remove the supplier (owner) BEFORE the redirect lands.
    remove_station0(&mut universe, &mut spatial, supplier_seg);
    spatial.tick(&mut universe);
    let drops = spatial.take_cargo_dropped();
    assert_eq!(
        drops.len(),
        1,
        "G: the doomed carry-home redirect is notified"
    );
    assert_eq!(drops[0].correlation, flight.request_id);
    assert_eq!(
        drops[0].station,
        StationRef::new(supplier_seg, StationId::new(0))
    );
    assert_eq!(drops[0].qty, flight.quantity);
}

/// **E (negative)** — a normal PUSH return with **no** redirect emits nothing.
/// The flight delivers to the (alive) demander, then the supplier (owner) is
/// removed while Returning empty. No owner-targeted deposit is pending ⇒ no
/// `CargoDropped` (the P1 gate must distinguish G from E).
#[test]
fn push_owner_removed_returning_no_redirect_no_drop() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_push_pair(50);
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    // Deliver (past dst_arrival_tick) to the ALIVE demander; then it returns.
    while universe.current_tick() <= flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        slot_count(&universe, demander_seg, StationId::new(0), flight.dst_slot),
        flight.quantity,
        "fixture: cargo delivered to the alive demander",
    );
    assert!(universe.current_tick() < flight.return_tick);

    remove_station0(&mut universe, &mut spatial, supplier_seg);
    for _ in 0..5 {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_cargo_dropped().is_empty(),
            "E: no redirect → nothing lost → no notify",
        );
        assert!(
            spatial.take_bounced_redeposits().is_empty(),
            "E: no carry-home"
        );
    }
}

/// **A — PUSH `OwnerKilledOutbound` (cargo aboard) drops + notifies.** The
/// supplier (owner) is removed while the drone is Outbound with cargo ALREADY
/// picked up (the withdraw fired-and-debited before the removal). The delivery
/// deposit at the alive demander is cancel-swept ⇒ the aboard cargo is lost ⇒
/// observational `CargoDropped`, attributed to the removed owner/supplier.
#[test]
fn push_owner_removed_outbound_drops_aboard_cargo() {
    let (mut universe, mut spatial, supplier_seg, _demander_seg) = build_push_pair(50);
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    // Aboard: tick PAST dispatch so the withdraw fires-and-debits (supplier
    // alive), then remove the supplier while the flight is still Outbound.
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() < flight.dst_arrival_tick,
        "fixture: cargo aboard, not yet delivered",
    );

    remove_station0(&mut universe, &mut spatial, supplier_seg);
    // Drive past the cancel apply (removal + pipeline delay) + its react.
    let mut drops = Vec::new();
    for _ in 0..(flight.dst_arrival_tick - universe.current_tick() + 3) {
        spatial.tick(&mut universe);
        drops.extend(spatial.take_cargo_dropped());
    }
    assert_eq!(
        drops.len(),
        1,
        "A: the lost aboard delivery is notified once"
    );
    assert_eq!(drops[0].correlation, flight.request_id);
    assert_eq!(
        drops[0].station,
        StationRef::new(supplier_seg, StationId::new(0))
    );
    assert_eq!(drops[0].qty, flight.quantity);
}

/// **A′ (negative, the ABA-skip guard)** — a PUSH `OwnerKilledOutbound` where
/// the supplier is removed BEFORE its withdraw fires. The withdraw then
/// ABA-skips at the tombstoned supplier (no debit, no pickup), so NO cargo was
/// ever aboard ⇒ no `CargoDropped` (the "no pickup → no-op" invariant — a
/// cancel-sweep-based notify would have false-fired here, since by cancel time
/// the ABA-skipped withdraw is indistinguishable from a fired-and-debited one).
#[test]
fn push_owner_removed_before_pickup_no_drop() {
    let (mut universe, mut spatial, supplier_seg, _demander_seg) = build_push_pair(50);
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    // Remove the supplier at/before dispatch_tick — the withdraw has NOT fired.
    assert!(
        universe.current_tick() <= flight.dispatch_tick,
        "fixture: removal precedes the withdraw fire",
    );
    remove_station0(&mut universe, &mut spatial, supplier_seg);
    for _ in 0..(flight.dst_arrival_tick - universe.current_tick() + 5) {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_cargo_dropped().is_empty(),
            "A′: withdraw ABA-skips (no pickup) → no false drop",
        );
        assert!(
            spatial.take_bounced_redeposits().is_empty(),
            "A′: no carry-home (owner gone)",
        );
    }
}

/// **D (negative)** — a PULL `OwnerKilledOutbound` removed BEFORE its far
/// pickup carries nothing (empty outbound): its withdraw is still pending on
/// the far supplier ⇒ not aboard ⇒ no `CargoDropped`.
#[test]
fn pull_owner_removed_outbound_pre_pickup_no_drop() {
    let (mut universe, mut spatial, _supplier_seg, demander_seg) = build_pull_pair();
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Pull);
    // Still Outbound (before the far pickup at dst_arrival_tick): no cargo.
    assert!(universe.current_tick() < flight.dst_arrival_tick);

    remove_station0(&mut universe, &mut spatial, demander_seg);
    for _ in 0..(flight.return_tick - universe.current_tick() + 3) {
        spatial.tick(&mut universe);
        assert!(
            spatial.take_cargo_dropped().is_empty(),
            "D: empty outbound (pickup swept) → nothing aboard → no notify",
        );
    }
}

/// **D-loss (the round-3 boundary)** — a PULL owner removed at its far-pickup
/// tick, while still classified `OwnerKilledOutbound`. Its withdraw fires on
/// the ALIVE far supplier (debits) BEFORE the cancel sweeps it, so the cargo IS
/// picked up; the home delivery is then lost ⇒ `CargoDropped`. The direction-
/// aware aboard gate catches this (a PUSH-style observed `!pending` gate would
/// have missed it — the far supplier is alive, not the removed owner).
#[test]
fn pull_owner_removed_at_pickup_boundary_drops() {
    let (mut universe, mut spatial, _supplier_seg, demander_seg) = build_pull_pair();
    let flight = dispatch_one_flight(&mut universe, &mut spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Pull);
    // Tick to the far-pickup tick itself: the flight is still Outbound at the
    // between-tick cleanup, but this tick's wave fires-and-debits the withdraw.
    while universe.current_tick() < flight.dst_arrival_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(universe.current_tick(), flight.dst_arrival_tick);

    remove_station0(&mut universe, &mut spatial, demander_seg);
    let mut drops = Vec::new();
    for _ in 0..(flight.return_tick - universe.current_tick() + 3) {
        spatial.tick(&mut universe);
        drops.extend(spatial.take_cargo_dropped());
    }
    assert_eq!(
        drops.len(),
        1,
        "D-loss: the boundary pickup + lost home delivery is notified once",
    );
    assert_eq!(drops[0].correlation, flight.request_id);
    assert_eq!(
        drops[0].station,
        StationRef::new(demander_seg, StationId::new(0))
    );
    assert_eq!(drops[0].qty, flight.quantity);
}

/// Build a PUSH supplier (2 drones, seeded) + TWO **equidistant** zero-drone
/// demanders on one world, for `mirror` ∈ {server, client-mirror}. Identical
/// construction (same ids/coords/seed) ⇒ lockstep-comparable. Segment ids:
/// supplier `(0,0)`, demander-A `(1,0)`, demander-B `(2,0)` — so A's flight
/// `RequestId` (rooted at the demander) sorts BEFORE B's.
fn build_two_demander_pair(
    mirror: bool,
) -> (
    Universe,
    SpatialSim,
    WorldId,
    SegmentId,
    SegmentId,
    SegmentId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = if mirror {
        SpatialSim::new_client_mirror()
    } else {
        SpatialSim::new()
    };
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 20_000);
    let (_a_node, a_net) = add_power_network_in(&mut universe, world, 20_000);
    let (_b_node, b_net) = add_power_network_in(&mut universe, world, 20_000);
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
        100,
        TEST_CFG,
    );
    // Equidistant (distance 80 from the supplier at the origin) ⇒ identical
    // travel ⇒ identical carry-home `at_tick` ⇒ the two redirects share one
    // `(supplier, at_tick)` `effect_apply_queue` bucket.
    let dem_a = build_drone_zero_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        a_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(80, 0),
        TEST_CFG,
    );
    let dem_b = build_drone_zero_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(2, 0),
        b_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 80),
        TEST_CFG,
    );
    // Pre-fill each demander (capacity 100) to 50 so its free space caps a
    // push flight at 50 — the supplier's 100 stock then splits into TWO
    // flights (50 to each demander) instead of one full-batch flight.
    for dem in [dem_a, dem_b] {
        station_slot_add_items_via_queue(
            &mut universe,
            StationRef::new(dem, StationId::new(0)),
            StationSlotId(0),
            50,
        );
    }
    (universe, spatial, world, supplier, dem_a, dem_b)
}

/// **Cross-peer determinism guard (the review-critical class).** Two
/// cargo-aboard PUSH flights to two equidistant demanders are removed in the
/// SAME tick, in **reverse** of their `RequestId` order (demander-B before
/// demander-A). Both carry-homes land in one `(supplier, at_tick)`
/// `effect_apply_queue` bucket. The server enqueues them locally (in `react`,
/// post-flights) and broadcasts them; a client **mirror** applies the wire
/// `BouncedRedeposit`s. Their hashed `effect_apply_queue` bucket `Vec` — and
/// thus `world_state_hash` — must stay byte-identical through the whole
/// carry-home window.
///
/// This is the exact class the P0 review fix addresses: composing the carry-
/// home at the (cleanup) removal but enqueuing it in `react` in the final
/// correlation-sorted order makes the server's local order match the sorted
/// wire the mirror applies. A regression to a cleanup-order local enqueue would
/// diverge here (the reverse removal order ≠ the correlation order) while
/// staying invisible to the single-peer parity oracle (the deposits commute).
#[test]
fn two_carry_homes_same_bucket_stay_lockstep_across_peers() {
    let (mut su, mut ss, world, sup, dem_a, dem_b) = build_two_demander_pair(false);
    let (mut cu, mut cs, _cw, _csup, _cda, _cdb) = build_two_demander_pair(true);

    // One lockstep step: server ticks, then the mirror ingests the server's
    // wire outputs (flights, then cancels, then carry-home redirects — the
    // production client ingest order) before its own tick.
    let lockstep =
        |su: &mut Universe, ss: &mut SpatialSim, cu: &mut Universe, cs: &mut SpatialSim| {
            let outputs = ss.tick(su);
            let redeposits = ss.take_bounced_redeposits();
            for flight in &outputs.flights {
                cs.enqueue_flight_events(cu, flight);
            }
            for cancel in &outputs.demand_expirations {
                cs.queue_cancel(*cancel);
            }
            for op in &redeposits {
                cs.apply_bounced_redeposit(cu, op);
            }
            cs.tick(cu);
        };
    let hashes_match =
        |su: &Universe, cu: &Universe| su.world_state_hash(world) == cu.world_state_hash(world);

    assert!(hashes_match(&su, &cu), "peers start in lockstep");

    // Dispatch: tick until BOTH flights are airborne and past their pickup
    // (cargo aboard) but before either delivery.
    let mut aboard = false;
    for _ in 0..200 {
        lockstep(&mut su, &mut ss, &mut cu, &mut cs);
        assert!(hashes_match(&su, &cu), "lockstep holds during dispatch");
        let flights: Vec<_> = ss.active_flights().map(|af| af.flight).collect();
        if flights.len() == 2 {
            let ct = su.current_tick();
            if flights
                .iter()
                .all(|f| ct > f.dispatch_tick && ct < f.dst_arrival_tick)
            {
                aboard = true;
                break;
            }
        }
    }
    assert!(
        aboard,
        "fixture: both flights must be simultaneously cargo-aboard",
    );

    // Remove demander-B THEN demander-A (reverse of their RequestId order) in
    // the SAME tick, on BOTH peers. Two Converted PUSH carry-homes, one bucket,
    // cleanup order = reverse of correlation order.
    for (u, s) in [(&mut su, &mut ss), (&mut cu, &mut cs)] {
        for seg in [dem_b, dem_a] {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_station(StationId::new(0));
            s.commit_segment_batch_paired(u, seg, batch)
                .unwrap()
                .unwrap();
        }
    }

    // Drive well past the carry-home apply (return leg): the two redirects
    // enqueue + fire; the mirror must never diverge.
    let sup_before = slot_count(&su, sup, StationId::new(0), StationSlotId(0));
    for _ in 0..80 {
        lockstep(&mut su, &mut ss, &mut cu, &mut cs);
        assert!(
            hashes_match(&su, &cu),
            "lockstep holds through the two same-bucket carry-homes at tick {}",
            su.current_tick(),
        );
    }
    // Both carried home (conserved): the supplier regained the two cargos.
    let sup_after = slot_count(&su, sup, StationId::new(0), StationSlotId(0));
    assert!(
        sup_after > sup_before,
        "the two carry-home redirects landed back at the supplier (conserved)",
    );
}
