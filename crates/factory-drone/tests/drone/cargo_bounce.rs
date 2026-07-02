//! Integration tests for drone cargo resilience to a mid-flight
//! demander **retype** — the deposit-bounce → server-authoritative react.
//!
//! The "drone owns its cargo in transit" model: a `PortDeposit` is
//! attempted at apply against live slot state and **bounces** (no
//! mutation, a transient report) when the demander slot has been re-typed
//! since the flight was scheduled. The spatial addon reacts in `post_core`:
//!
//! * **PUSH** demander-retype → the bounce lands at the far demander; the
//!   cargo is redirected home to the owner/supplier slot on the return leg
//!   (`BouncedRedeposit`), conserving the total.
//! * **PULL** demander-retype (the demander IS the owner/home) → the
//!   bounce lands at the owner; the addon **drops** the cargo (an observational
//!   `CargoDropped`, a deliberate conservation exit).
//! * **PUSH re-bounce** (the redirect's owner slot was ALSO retyped) →
//!   bounded one-hop recursion terminating in a drop.
//!
//! Mirrors the cross-item **withdraw** guard tests in `station_slot_aba.rs`
//! (`x1`/`x2`); this is the symmetric demander-side coverage. Retypes use
//! the scheduled paired commit (slot-retypes are scheduled-only).

use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    StationId, StationRef, StationSlotId, TransportMode,
};

use super::super::common::{
    ITEM_A, ITEM_B, setup_two_segment_pair, station_slot_add_items_via_queue,
};

/// Slot-0 `item_count` for a station (0 if absent).
fn slot_count(universe: &Universe, seg: SegmentId, station: StationId) -> u16 {
    let seg_arc = universe.segment(seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station)
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

/// Slot-0 configured item type for a station.
fn slot_type(universe: &Universe, seg: SegmentId, station: StationId) -> Option<ItemType> {
    let seg_arc = universe.segment(seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .slot_item_type(station, StationSlotId(0))
}

/// Re-type station-0 slot-0 on `seg` to `item` via the scheduled
/// paired commit (slot-retypes are scheduled-only; the Scheduled
/// apply-context lets the op through and applies it synchronously).
fn retype_slot0(universe: &mut Universe, spatial: &mut SpatialSim, seg: SegmentId, item: ItemType) {
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(item));
    spatial
        .commit_segment_batch_paired_scheduled(universe, seg, batch)
        .unwrap()
        .unwrap();
}

/// Tick the spatial sim until `core.current_tick()` reaches `target + 1`,
/// i.e. until the wave for tick `target` (and its `post_core`) has run.
fn tick_through(universe: &mut Universe, spatial: &mut SpatialSim, target: u32) {
    while universe.current_tick() < target + 1 {
        spatial.tick(universe);
    }
}

/// PUSH demander-retype → carry-home redirect. The deposit bounces at the
/// far demander, the server enqueues a redirect back to the owner/supplier
/// slot AND emits a `BouncedRedeposit`, and the cargo lands home at
/// `return_tick`. Total conserved end-to-end.
#[test]
fn push_demander_retype_redirects_cargo_home_conserved() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    // Supplier (owner for PUSH) seeded with 50 ITEM_A.
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    let dispatch_tick = t0 + 3;
    let delivery_tick = dispatch_tick + 5; // dst_arrival_tick
    let return_tick = delivery_tick + 2;
    // PUSH flight: supplier(src/owner) → demander(dst), 7 of ITEM_A.
    let flight = FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::from_segment(supplier_seg, 1),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: delivery_tick,
        return_tick,
        // Unpowered NONE stamp: cargo conservation under test, not the
        // trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    spatial.enqueue_flight_events(&universe, &flight);

    // Re-type the DEMANDER slot ITEM_A→ITEM_B after enqueue, before delivery.
    retype_slot0(&mut universe, &mut spatial, demander_seg, ITEM_B);
    assert_eq!(
        slot_type(&universe, demander_seg, StationId::new(0)),
        Some(ITEM_B),
        "fixture: demander retyped before delivery",
    );

    // Tick through delivery (but not yet the return). The withdraw fired at
    // dispatch (supplier 50→43); the deposit bounced at the demander.
    tick_through(&mut universe, &mut spatial, delivery_tick);
    assert!(
        universe.current_tick() < return_tick + 1,
        "fixture: not yet past the return tick",
    );
    assert_eq!(
        slot_count(&universe, demander_seg, StationId::new(0)),
        0,
        "deposit bounced — no cross-item items at the retyped demander",
    );
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "supplier debited by the withdraw (50−7); redirect not yet applied",
    );
    // The server emitted exactly one carry-home redirect op for the wire.
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(redirects.len(), 1, "one BouncedRedeposit emitted");
    let op = redirects[0];
    assert_eq!(
        op.origin_seg, supplier_seg,
        "redirect targets the owner segment"
    );
    assert_eq!(op.station, StationId::new(0));
    assert_eq!(op.slot, StationSlotId(0));
    assert_eq!(op.item, ITEM_A);
    assert_eq!(op.qty, 7);
    assert_eq!(
        op.at_tick, return_tick,
        "future-stamped at the return arrival"
    );
    assert_eq!(op.correlation, flight.request_id);
    // No drop on a PUSH redirect.
    assert!(
        spatial.take_cargo_dropped().is_empty(),
        "PUSH redirect does not drop"
    );

    // Tick through the return: the redirect deposit lands back in the
    // owner/supplier slot (43→50). Cargo is home; total conserved.
    tick_through(&mut universe, &mut spatial, return_tick);
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        50,
        "cargo rode home on the return leg — supplier back to 50 (conserved)",
    );
    assert_eq!(
        slot_count(&universe, demander_seg, StationId::new(0)),
        0,
        "demander never received the cross-item cargo",
    );
}

/// Save-in-window (design §12 / §6): the PUSH carry-home redirect rides the
/// **core** `effect_apply_queue` save, so a save/restore taken AFTER the
/// bounce+react (redirect enqueued) but BEFORE the return must still land the
/// cargo home — verifying §6's "save is free" claim for the redirect.
#[test]
fn push_redirect_survives_save_restore_in_window() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let dispatch_tick = universe.current_tick() + 3;
    let delivery_tick = dispatch_tick + 5;
    let return_tick = delivery_tick + 2;
    let flight = FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::from_segment(supplier_seg, 1),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: delivery_tick,
        return_tick,
        // Unpowered NONE stamp: cargo conservation under test, not the
        // trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    spatial.enqueue_flight_events(&universe, &flight);
    retype_slot0(&mut universe, &mut spatial, demander_seg, ITEM_B);

    // Tick through delivery: the deposit bounces; the react enqueues the
    // redirect at `return_tick` on the supplier (in the core effect queue).
    tick_through(&mut universe, &mut spatial, delivery_tick);
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "fixture: supplier debited, redirect pending (not yet applied)",
    );

    // SAVE at the in-window tick boundary, then RESTORE into a fresh paired sim
    // (the redirect rides the core `effect_apply_queue` half of the save).
    let bytes = spatial.to_save_bytes(&universe).expect("save");
    let (mut universe, mut spatial) = SpatialSim::from_save_bytes(&bytes).expect("restore");

    // Tick the RESTORED sim through the return: the saved redirect still fires.
    tick_through(&mut universe, &mut spatial, return_tick);
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        50,
        "the redirect survived the save and landed home (conserved across restore)",
    );
    assert_eq!(
        slot_count(&universe, demander_seg, StationId::new(0)),
        0,
        "demander (still retyped) never received the cargo",
    );
}

/// PULL demander-retype → drop. For PULL the demander IS the owner/home;
/// the deposit fires (and bounces) at the owner on the return leg, so the
/// addon drops the cargo and emits an observational `CargoDropped`. The pickup
/// already debited the far supplier, so the total is `pre − dropped`.
#[test]
fn pull_demander_retype_drops_cargo_and_emits_cargo_dropped() {
    // Reuse the two-segment pair: seg0 has the drones/energy, so it is the
    // PULL OWNER (home/demander); seg1 is the far supplier (cargo pickup).
    let (mut universe, mut spatial, owner_seg, supplier_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    // Seed the far supplier (PULL pickup endpoint) with 50 ITEM_A.
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    let dispatch_tick = t0 + 3;
    let delivery_tick = dispatch_tick + 5; // dst_arrival_tick (outbound)
    let return_tick = delivery_tick + 2; // PULL deposit fires here, at the owner
    // PULL flight: src/owner = seg0 (home), dst = seg1 (supplier pickup).
    let flight = FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::from_segment(owner_seg, 1),
        network_id: DroneNetworkId(0),
        src: StationRef::new(owner_seg, StationId::new(0)),
        dst: StationRef::new(supplier_seg, StationId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: delivery_tick,
        return_tick,
        // Unpowered NONE stamp: cargo conservation under test, not the
        // trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    spatial.enqueue_flight_events(&universe, &flight);

    // Re-type the OWNER/home slot ITEM_A→ITEM_B before the return-leg deposit.
    retype_slot0(&mut universe, &mut spatial, owner_seg, ITEM_B);

    // Tick through the return: the pickup debited the far supplier (50→43);
    // the deposit bounces at the retyped owner → DROP.
    tick_through(&mut universe, &mut spatial, return_tick);

    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "far supplier debited by the pickup (50−7)",
    );
    assert_eq!(
        slot_count(&universe, owner_seg, StationId::new(0)),
        0,
        "owner/home received nothing — the deposit dropped",
    );
    // No redirect; exactly one observational drop notification.
    assert!(
        spatial.take_bounced_redeposits().is_empty(),
        "PULL bounce drops, never redirects",
    );
    let drops = spatial.take_cargo_dropped();
    assert_eq!(drops.len(), 1, "one CargoDropped emitted");
    assert_eq!(
        drops[0].station,
        StationRef::new(owner_seg, StationId::new(0))
    );
    assert_eq!(drops[0].item, ITEM_A);
    assert_eq!(drops[0].qty, 7);
    assert_eq!(drops[0].correlation, flight.request_id);
}

/// PUSH re-bounce: the demander AND the owner/supplier are both retyped, so
/// the carry-home redirect bounces AGAIN at the owner. Bounded one-hop
/// recursion → the cargo is dropped (with `CargoDropped`), not redirected
/// in an unbounded loop.
#[test]
fn push_redirect_rebounce_when_owner_also_retyped_drops() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    let dispatch_tick = t0 + 3;
    let delivery_tick = dispatch_tick + 5;
    let return_tick = delivery_tick + 2;
    let flight = FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::from_segment(supplier_seg, 1),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: delivery_tick,
        return_tick,
        // Unpowered NONE stamp: cargo conservation under test, not the
        // trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    spatial.enqueue_flight_events(&universe, &flight);

    // Retype the demander before delivery (forces the deposit bounce).
    retype_slot0(&mut universe, &mut spatial, demander_seg, ITEM_B);

    // Tick PAST dispatch so the withdraw fires while the supplier is still
    // ITEM_A — the cargo home-bound is REAL (supplier 50→43).
    tick_through(&mut universe, &mut spatial, dispatch_tick);
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "withdraw took real cargo before the owner is retyped",
    );
    // NOW retype the owner/supplier (after pickup, before the return-leg
    // redirect) so the carry-home redirect re-bounces.
    retype_slot0(&mut universe, &mut spatial, supplier_seg, ITEM_B);

    // The deposit bounces at the demander and the server redirects to the
    // (now ITEM_B) owner slot.
    tick_through(&mut universe, &mut spatial, delivery_tick);
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(
        redirects.len(),
        1,
        "the original bounce still redirects home"
    );
    assert_eq!(redirects[0].origin_seg, supplier_seg);

    // Tick through the return: the redirect deposit bounces AGAIN at the
    // retyped owner → drop. One CargoDropped, no further redirect.
    tick_through(&mut universe, &mut spatial, return_tick);
    let redirects2 = spatial.take_bounced_redeposits();
    assert!(
        redirects2.is_empty(),
        "the re-bounce drops — no second redirect (bounded one-hop recursion)",
    );
    let drops = spatial.take_cargo_dropped();
    assert_eq!(drops.len(), 1, "the re-bounce emits one CargoDropped");
    assert_eq!(
        drops[0].station,
        StationRef::new(supplier_seg, StationId::new(0))
    );
    assert_eq!(drops[0].item, ITEM_A);
    assert_eq!(drops[0].qty, 7);
    // Conservation exit: 43 left at the supplier + 7 dropped == the original 50.
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "re-bounced cargo dropped, not re-added — supplier stays at 43 (43 + 7 dropped = 50)",
    );
    assert_eq!(slot_count(&universe, demander_seg, StationId::new(0)), 0);
}

/// Determinism: when ≥2 PUSH deposits bounce the same tick and redirect into
/// the SAME `(owner, at_tick)` `effect_apply_queue` bucket, the redirect
/// enqueue order (which is hashed/saved) must be reproducible — independent of
/// the non-deterministic worker-grab order the parallel post-gen visit
/// collects bounces in. `react_to_deposit_bounces` sorts by the per-flight
/// `correlation`, so the output order is total and deterministic. This test
/// feeds a deliberately reverse-correlation INPUT order (flight idx 2 enqueued
/// before idx 1) and asserts the emitted redirects come out correlation-sorted.
#[test]
fn multiple_same_bucket_redirects_are_correlation_ordered_and_conserved() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    // Supplier seeded with 50 ITEM_A; two flights of 7 each pick up 14.
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );

    let t0 = universe.current_tick();
    let dispatch_tick = t0 + 3;
    let delivery_tick = dispatch_tick + 5;
    let return_tick = delivery_tick + 2;
    let push_flight = |request_idx: u16| FlightInfo {
        flight_id: FlightId(request_idx as u32),
        request_id: RequestId::from_segment(supplier_seg, request_idx as u32),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 7,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: delivery_tick,
        return_tick,
        // Unpowered NONE stamp: cargo conservation under test, not the
        // trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    // Enqueue idx 2 BEFORE idx 1 — the deposits land in that (reverse-
    // correlation) order in the shared `(demander, delivery_tick)` bucket, so
    // the bounces are collected reverse-sorted. Both flights share the same
    // dispatch/delivery/return ticks, so both redirects target the SAME
    // `(supplier, return_tick)` bucket.
    let flight_hi = push_flight(2);
    let flight_lo = push_flight(1);
    spatial.enqueue_flight_events(&universe, &flight_hi);
    spatial.enqueue_flight_events(&universe, &flight_lo);

    // Retype the shared demander slot so BOTH deposits bounce.
    retype_slot0(&mut universe, &mut spatial, demander_seg, ITEM_B);

    // Tick through delivery: both deposits bounce; the react redirects both.
    tick_through(&mut universe, &mut spatial, delivery_tick);
    let redirects = spatial.take_bounced_redeposits();
    assert_eq!(redirects.len(), 2, "both bounces redirect home");
    // Deterministic correlation order despite the reverse-correlation input.
    assert!(
        redirects[0].correlation < redirects[1].correlation,
        "redirects are emitted in deterministic correlation order (sort applied)",
    );
    assert_eq!(redirects[0].correlation, flight_lo.request_id);
    assert_eq!(redirects[1].correlation, flight_hi.request_id);
    // Both target the same owner bucket.
    assert!(redirects.iter().all(|op| op.origin_seg == supplier_seg
        && op.slot == StationSlotId(0)
        && op.at_tick == return_tick));
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        36,
        "supplier debited by both withdraws (50 − 14)",
    );

    // Tick through the return: both redirects land back at the supplier.
    tick_through(&mut universe, &mut spatial, return_tick);
    assert_eq!(
        slot_count(&universe, supplier_seg, StationId::new(0)),
        50,
        "both carried-home redirects landed — supplier back to 50 (conserved)",
    );
    assert_eq!(slot_count(&universe, demander_seg, StationId::new(0)), 0);
}
