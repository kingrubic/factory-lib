//! Integration tests for outgoing-cargo reservation
//! (`StationSlots.reserved_outgoing`), the item-side analog of the
//! substrate-level energy reservation (`reserved_energy`).
//!
//! Exercises reserve-at-commit (both ingress paths), the happy-path clear
//! at `Withdraw`, cancel-lane release, the stale-cache over-commit
//! wholesale drop (charge untouched — #191 replaced the commit-time
//! energy reserve/rollback with drain-at-dispatch), the external-removal
//! guard, and the partial-subscription (absent supplier segment)
//! distinction.
//!
//! The belt-contended end-to-end case (the over-delivery race itself,
//! plus the cancel-resumes-belt wake) lives in
//! `belt_station_integration.rs`; the cancel-release ABA case lives in
//! `station_slot_aba.rs`.

use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_drone::SpatialSim;
use factory_drone::drone_coord::NetworkOutputs;
use factory_drone::{CancelFlightRef, CancelOp};
use factory_drone::{FlightDirection, FlightDisposition, FlightInfo};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, ItemType, RequestId, SegmentId, StationId, StationRef, StationSlotId,
    TransportMode,
};

use super::super::common::{self, station_slot_add_items_via_queue};

const ITEM_A: ItemType = 1;

/// Reads the supplier slot's `(item_count, reserved_outgoing)`.
/// `available_to_supply = item_count - reserved_outgoing`.
fn supplier_item_pair(universe: &Universe, supplier_seg: SegmentId, slot_idx: usize) -> (u16, u16) {
    let seg_arc = universe.segment(supplier_seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    let arrays = seg.port_state().station_arrays();
    (
        arrays.slot_state_item_count(0, slot_idx).unwrap_or(0),
        arrays
            .slot_state_reserved_outgoing(0, slot_idx)
            .unwrap_or(0),
    )
}

/// Reads a demand slot's `item_count`.
fn demander_item_count(universe: &Universe, demander_seg: SegmentId, slot_idx: usize) -> u16 {
    let seg_arc = universe.segment(demander_seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .slot_state_item_count(0, slot_idx)
        .unwrap_or(0)
}

/// Two-segment pair (supplier slot 0 = supply, demander slot 0 = demand),
/// supplier pre-seeded with `items` in slot 0 and a linked power buffer
/// charged to 1000 J (#191).
fn setup_with_items(items: u16) -> (Universe, SpatialSim, SegmentId, SegmentId) {
    let (mut universe, spatial, supplier_seg, demander_seg, _power_source) =
        common::setup_two_segment_pair(1000, 8);
    if items > 0 {
        station_slot_add_items_via_queue(
            &mut universe,
            StationRef::new(supplier_seg, StationId::new(0)),
            StationSlotId(0),
            items,
        );
    }
    (universe, spatial, supplier_seg, demander_seg)
}

/// PUSH flight supplier→demander with the given quantity / small energy.
fn push_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    quantity: u16,
    request_idx: u16,
) -> FlightInfo {
    // delivery_offset 2, energy_cost 50 (well under the seeded 1000 J).
    common::synthetic_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        50,
        quantity,
        request_idx,
    )
}

fn owner_cancel(flight: &FlightInfo, demander_seg: SegmentId, apply_at_tick: u32) -> CancelOp {
    CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick,
        flight: Some(CancelFlightRef {
            src_segment: flight.src.segment,
            dst_segment: flight.dst.segment,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: flight.direction,
        }),
        target_never_enqueued: false,
    }
}

/// Reserve at commit drops `available_to_supply` (raw count unchanged);
/// the `Withdraw` then removes exactly the reserved quantity AND clears
/// the reservation.
#[test]
fn reserve_drops_available_then_withdraw_clears() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 0));

    let dispatch_tick = universe.current_tick() + 2;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 10, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Post-commit: 10 reserved, raw still 50 (available_to_supply = 40).
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 10));

    // Tick through dispatch — the Withdraw removes 10 and clears reserved.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (40, 0));
}

/// Multiple in-flight reservations accumulate; total reserved == Σ qty.
#[test]
fn multiple_reservations_sum() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(100);
    let dispatch_tick = universe.current_tick() + 5;
    let qtys = [10u16, 15, 20];
    for (i, q) in qtys.iter().enumerate() {
        let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, *q, i as u16 + 1);
        spatial.enqueue_flight_events(&universe, &flight);
    }
    let total: u16 = qtys.iter().sum();
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (100, total));

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    // All fire on the same dispatch_tick → raw drops by total, reserved 0.
    assert_eq!(
        supplier_item_pair(&universe, supplier_seg, 0),
        (100 - total, 0)
    );
}

/// Cancel BEFORE pickup releases the outgoing reservation (items stay).
#[test]
fn cancel_before_pickup_releases_outgoing() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    let dispatch_tick = universe.current_tick() + 5;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 10, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 10));

    let cancel_tick = universe.current_tick() + 1;
    spatial.queue_cancel(owner_cancel(&flight, demander_seg, cancel_tick));
    while universe.current_tick() < cancel_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() <= dispatch_tick,
        "cancel before pickup"
    );
    // Reservation released, items untouched.
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 0));

    // A later flight can reserve against the freed availability.
    let f2 = push_flight(supplier_seg, demander_seg, dispatch_tick + 5, 30, 2);
    spatial.enqueue_flight_events(&universe, &f2);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 30));
}

/// Cancel AFTER the `Withdraw` applied is a no-op on the reservation
/// (already cleared by the fired Withdraw; not in the queue → not swept).
#[test]
fn cancel_after_apply_no_op() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    let dispatch_tick = universe.current_tick() + 2;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 10, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (40, 0));

    let cancel_tick = universe.current_tick() + 1;
    spatial.queue_cancel(owner_cancel(&flight, demander_seg, cancel_tick));
    while universe.current_tick() < cancel_tick + 1 {
        spatial.tick(&mut universe);
    }
    // Unchanged: the Withdraw already fired, nothing to release.
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (40, 0));
}

/// Converted disposition RELEASES the outgoing reservation — the INVERSE
/// of the energy contract (`Withdraw` IS in the Converted substrate mask;
/// a Converted flight returns cargo to source, so the supplier keeps its
/// items). Pins the mask so a future change that drops `Withdraw` from the
/// Converted mask (leaving cargo reserved forever) is caught here.
#[test]
fn converted_releases_outgoing_reservation() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    let dispatch_tick = universe.current_tick() + 5;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 10, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 10));

    let cancel_tick = universe.current_tick() + 1;
    let mut op = owner_cancel(&flight, demander_seg, cancel_tick);
    op.disposition = FlightDisposition::Converted {
        new_return_tick: dispatch_tick + 10,
    };
    spatial.queue_cancel(op);
    while universe.current_tick() < cancel_tick + 1 {
        spatial.tick(&mut universe);
    }
    // Converted cancelled the pickup before dispatch → reservation released.
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 0));
}

/// A cancel that releases a supplier's outgoing reservation arms that
/// segment's periodic capacity broadcast to fire at the cancel tick's
/// `post_core`, re-advertising the freed capacity ~1 tick later instead of
/// waiting up to a full `CAPACITY_BROADCAST_INTERVAL` (10 ticks) for the next
/// scheduled periodic. Observed via the sibling (demander) segment's supplier
/// cache, which the post_core scatter populates only when a broadcast fires;
/// a no-cancel negative control confirms no broadcast lands by the cancel tick
/// on its own.
#[test]
fn cancel_release_pokes_early_capacity_broadcast() {
    fn sibling_cache_empty(spatial: &SpatialSim, demander_seg: SegmentId) -> bool {
        spatial
            .segment_spatial(demander_seg)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            // Per-network sub-caches — "empty" = no supplier cached
            // in any network's sub-cache.
            .supplier_caches()
            .values()
            .all(|c| c.is_empty())
    }

    // Dispatch far out so the Withdraw never fires before the cancel; the
    // cancel tick (+3) is well short of the first natural periodic (~10).
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    let dispatch_tick = universe.current_tick() + 50;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 10, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 10));
    assert!(
        sibling_cache_empty(&spatial, demander_seg),
        "no broadcast has fired yet"
    );

    let cancel_tick = universe.current_tick() + 3;
    spatial.queue_cancel(owner_cancel(&flight, demander_seg, cancel_tick));
    while universe.current_tick() < cancel_tick + 1 {
        spatial.tick(&mut universe);
    }
    // Reservation released, and the early broadcast reached the sibling cache.
    assert_eq!(
        supplier_item_pair(&universe, supplier_seg, 0),
        (50, 0),
        "cancel released the outgoing reservation"
    );
    assert!(
        !sibling_cache_empty(&spatial, demander_seg),
        "the cancel-release poke fired the periodic at the cancel tick: the \
         freed capacity reached the sibling cache before any natural periodic"
    );

    // Negative control: identical flight, NO cancel — the sibling cache is
    // still empty at the same tick (no natural periodic has fired yet), so the
    // population above is attributable to the poke.
    let (mut universe2, mut spatial2, supplier_seg2, demander_seg2) = setup_with_items(50);
    let f2 = push_flight(supplier_seg2, demander_seg2, dispatch_tick, 10, 1);
    spatial2.enqueue_flight_events(&universe2, &f2);
    while universe2.current_tick() < cancel_tick + 1 {
        spatial2.tick(&mut universe2);
    }
    assert!(
        sibling_cache_empty(&spatial2, demander_seg2),
        "without the cancel, no broadcast lands by the cancel tick"
    );
}

/// Server-batched ingress reserves outgoing for every committed flight.
#[test]
fn enqueue_outputs_reserves_in_batched_path() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(100);
    let dispatch_tick = universe.current_tick() + 3;
    let flights: Vec<FlightInfo> = (0..3)
        .map(|i| push_flight(supplier_seg, demander_seg, dispatch_tick, 10, i as u16 + 1))
        .collect();
    let mut outputs = NetworkOutputs {
        demand_expirations: Vec::new(),
        flights,
    };
    spatial.enqueue_outputs(&universe, &mut outputs);
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (100, 30));

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (70, 0));
}

/// A stale supplier cache can commit a flight against availability a
/// belt has since drained. The checked reserve must DROP such a flight
/// wholesale — no Withdraw/Deposit AND no queued `PowerBufferDrain`
/// (#191: energy holds no core reservation; the drop happens before any
/// substrate enqueue, so the buffer's charge is never touched — the
/// new-model equivalent of the old "roll back the energy reserve").
/// Modeled by seeding the supplier with FEWER items than the flight
/// quantity, on a POWERED flight so a leaked drain would be visible as
/// a charge drop at dispatch.
#[test]
fn stale_cache_overcommit_skips_and_leaves_charge_untouched() {
    // Only 5 items, but the flight wants 10 (the belt "drained" the rest).
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        common::setup_two_segment_pair(1000, 8);
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        5,
    );
    assert_eq!(
        common::buffer_charge(&universe, supplier_seg, power_source.0),
        1000
    );

    let dispatch_tick = universe.current_tick() + 2;
    let flight = common::synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        50,
        10,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // No reservation taken (insufficient items), and the charge is
    // untouched (charge only ever moves at drain-apply; a dropped flight
    // enqueues no drain).
    assert_eq!(
        supplier_item_pair(&universe, supplier_seg, 0),
        (5, 0),
        "no outgoing reservation taken for an under-backed flight"
    );
    assert_eq!(
        common::buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "a dropped flight must not touch the buffer's charge"
    );

    // No Withdraw/Deposit/Drain enqueued → ticking past dispatch changes
    // nothing (supplier keeps its 5, demander receives nothing, charge
    // stays full — no duplication, no stray drain).
    while universe.current_tick() < dispatch_tick + 2 {
        spatial.tick(&mut universe);
    }
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0).0, 5);
    assert_eq!(demander_item_count(&universe, demander_seg, 0), 0);
    assert_eq!(
        common::buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "no queued drain may fire at dispatch for a dropped flight"
    );
}

/// An external `StationSlotRemoveItems` must respect a live outgoing
/// reservation — it can remove at most `available_to_supply` and must NOT
/// clear `reserved_outgoing` (else committed drone cargo is drained,
/// recreating over-delivery).
#[test]
fn external_remove_respects_reservation() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = setup_with_items(50);
    let dispatch_tick = universe.current_tick() + 10;
    let flight = push_flight(supplier_seg, demander_seg, dispatch_tick, 30, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    // 30 reserved, available_to_supply = 20.
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (50, 30));

    // Externally remove 40 — clamps to available (20), leaving the 30
    // reserved items + the reservation intact.
    let mut batch = SegmentMutationBatch::new();
    batch.station_slot_remove_items(StationId::new(0), StationSlotId(0), 40);
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();
    assert_eq!(
        supplier_item_pair(&universe, supplier_seg, 0),
        (30, 30),
        "external remove clamps to available and preserves the reservation"
    );

    // The drone still withdraws exactly its 30 (reservation honored) and
    // delivers exactly 30 — conservation holds, no over-delivery. Withdraw
    // fires at dispatch_tick; Deposit at the delivery tick (dispatch + 2).
    while universe.current_tick() < dispatch_tick + 3 {
        spatial.tick(&mut universe);
    }
    assert_eq!(supplier_item_pair(&universe, supplier_seg, 0), (0, 0));
    assert_eq!(demander_item_count(&universe, demander_seg, 0), 30);
}

/// A peer that does NOT hold the supplier segment (a
/// partially-subscribed client) must NOT reserve or reject on its account
/// — it applies only its local projection. Modeled with a PULL flight
/// whose owner/demander (`src`) is present but whose supplier (`dst`) is
/// absent: the outgoing reserve on the absent supplier is SKIPPED (not a
/// rejection), so the flight's queued effects on the PRESENT owner — its
/// trip-energy `PowerBufferDrain` (#191) — proceed and fire at dispatch.
#[test]
fn partial_subscription_absent_supplier_no_reserve_no_reject() {
    // setup_two_segment_pair builds a buffer-backed supplier (seg0,
    // charge=1000) and an unpowered demander (seg1). Use the powered seg0
    // as the PULL owner (`src`), and an unsubscribed/absent segment as the
    // cargo supplier (`dst`). The outgoing reserve on the absent supplier
    // is SKIPPED (not a rejection), so the powered flight's drain stays
    // queued — visible as the charge debit at the dispatch wave head. Had
    // the absent supplier been treated as a rejection, the flight would
    // have been dropped wholesale and no drain would ever fire.
    let (mut universe, mut spatial, supplier_seg, _demander_seg, owner_power_source) =
        common::setup_two_segment_pair(1000, 8);
    let absent_supplier = SegmentId::new(99, 0);

    let dispatch_tick = universe.current_tick() + 2;
    let flight = FlightInfo {
        flight_id: FlightId(7),
        request_id: RequestId::from_segment(supplier_seg, 7),
        network_id: DroneNetworkId(0),
        // PULL: src = owner/dispatcher (the powered seg0), dst = the cargo
        // supplier (an absent segment this peer never subscribed to).
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(absent_supplier, StationId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 5,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(100, 0),
        dst_pos: GlobalPosition::at_origin(0, 0),
        energy_cost: 50,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + 2,
        return_tick: dispatch_tick + 4,
        power_source: owner_power_source.0,
        power_source_generation: owner_power_source.1,
    };

    let before = common::buffer_charge(&universe, supplier_seg, owner_power_source.0);
    spatial.enqueue_flight_events(&universe, &flight);
    let after = common::buffer_charge(&universe, supplier_seg, owner_power_source.0);

    // No commit-time charge movement (#191: charge moves only at
    // drain-apply; there is no reservation column to observe).
    assert_eq!(before, 1000);
    assert_eq!(
        after, 1000,
        "enqueue must not move charge — the drain fires at dispatch-apply"
    );

    // Tick past dispatch — no panic; the present owner advances cleanly
    // and the queued drain debits the full cost at the dispatch wave head,
    // proving the absent-supplier skip did NOT drop the flight.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        common::buffer_charge(&universe, supplier_seg, owner_power_source.0),
        950,
        "absent supplier must not reject: the owner's queued drain fired"
    );
}

/// A station committed BEFORE its drone
/// network exists (deferred `network_id`) still gets its construction-
/// static coords into the per-network registry — via the network-create
/// backfill — so the segment-decoupled scheduler (which reads
/// coords only from the registry) can match it. Without the backfill the
/// registry would stay empty for these stations forever and scheduling
/// would silently never match them. (The existing network-first tests
/// prove `find_*` reads the registry correctly; this pins that the
/// backfill populates that same registry.)
#[test]
fn deferred_network_backfills_committed_station_coords() {
    let (_universe, spatial, supplier_seg, demander_seg, _power_source) =
        common::setup_two_segment_pair_network_last(1000, 8);

    let (_id, net_arc) = spatial
        .drone_networks_iter()
        .next()
        .expect("the network was created (network-last)");
    let net = net_arc.lock().expect("drone network lock");

    assert_eq!(
        net.station_coords(StationRef::new(supplier_seg, StationId::new(0))),
        Some(GlobalPosition::at_origin(0, 0)),
        "supplier coords backfilled at network creation",
    );
    assert_eq!(
        net.station_coords(StationRef::new(demander_seg, StationId::new(0))),
        Some(GlobalPosition::at_origin(100, 0)),
        "demander coords backfilled at network creation",
    );
}
