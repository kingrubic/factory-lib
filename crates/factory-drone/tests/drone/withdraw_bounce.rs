//! Integration tests for #200 P2 distance-based PULL pickup (P2c) and the
//! supplier-side **withdraw-bounce backstop** (P2a) — the supplier-side analog
//! of the demander-side deposit-bounce in `cargo_bounce.rs`.
//!
//! * **P2c (timing).** For PULL the supplier is the FAR endpoint, so the
//!   `PortWithdraw` fires when the drone physically reaches it
//!   (`dst_arrival_tick`), NOT at `dispatch_tick`. (PUSH is unchanged — the
//!   drone picks up at home.)
//! * **P2a (backstop).** A cross-item supplier withdraw (the supplier slot was
//!   re-typed since the flight was scheduled) bounces at apply: it removes
//!   nothing, releases the stale reservation, and reports the bounce so the
//!   addon's `post_core` react sweeps the paired (still-pending, future-keyed)
//!   `PortDeposit` at the demander — so no phantom cargo is fabricated. The
//!   minimum 1-tick flight leg guarantees the deposit is strictly after the
//!   withdraw, hence still pending when the bounce fires.
//!
//! The PUSH withdraw-bounce + sweep is covered by `station_slot_aba.rs::x2`;
//! this file covers the PULL direction (where the react recovers the demander
//! segment from `flight.src`, the owner/home) and the P2c pickup-tick move.

use factory_core::utils::TombstonedArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::{DroneCountChange, SegmentMutationBatch};
use factory_drone::mutation::{SpatialSegmentOp, StationWireRef, apply_wire_spatial_segment_batch};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, RequestId, SegmentId, StationId, StationRef, StationSlotId,
    TransportMode,
};

use super::super::common::{
    ITEM_A, ITEM_B, setup_two_segment_pair, station_slot_add_items_via_queue,
};

fn station_item_count(universe: &Universe, seg_id: SegmentId, station_id: StationId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station_id)
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

fn station_reserved_outgoing(universe: &Universe, seg_id: SegmentId, station_id: StationId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station_id)
        .and_then(|s| s.reserved_outgoing(0))
        .unwrap_or(0)
}

fn seed_supply(universe: &mut Universe, seg: SegmentId, items: u16) {
    station_slot_add_items_via_queue(
        universe,
        StationRef::new(seg, StationId::new(0)),
        StationSlotId(0),
        items,
    );
}

/// Bump a station's energy buffer directly (bypassing charging) so a PULL
/// flight — whose owner is the demander — can take its up-front energy reserve
/// at enqueue. Mirrors the supplier energy bump in `setup_two_segment_pair`.
fn bump_station_energy(universe: &Universe, seg: SegmentId, station: StationId, energy: u32) {
    let seg_arc = universe.segment(seg).unwrap();
    let mut s = seg_arc.lock().unwrap();
    let cid = s.port_state().station_arrays().power_consumer_id(station);
    s.power_buffers_mut().add_energy(cid, energy);
}

/// Give a station `n` local drones (via the spatial wire op) so a PULL flight —
/// whose owner is the demander — has a drone to dispatch (the demander in
/// `setup_two_segment_pair` is configured with zero local drones).
fn give_station_drones(
    universe: &Universe,
    spatial: &mut SpatialSim,
    seg: SegmentId,
    station: StationId,
    n: u16,
) {
    let generation = universe
        .segment_arc(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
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
/// `travel` is the per-leg flight time, so the supplier withdraw fires at
/// `dispatch + travel` (`dst_arrival_tick`) and the home deposit at
/// `dispatch + 2·travel` (`return_tick`).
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
        src: StationRef::new(demander_seg, StationId::new(0)),
        dst: StationRef::new(supplier_seg, StationId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 200,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + travel,
        return_tick: dispatch_tick + 2 * travel,
    }
}

/// P2c: the PULL supplier `PortWithdraw` fires at `dst_arrival_tick` (the drone
/// reaches the far supplier), NOT at `dispatch_tick`. Pre-P2c it fired early at
/// `dispatch_tick`, decrementing the supplier before the drone had flown there.
#[test]
fn pull_withdraw_fires_at_dst_arrival_not_dispatch() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _cid) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);
    bump_station_energy(&universe, demander_seg, StationId::new(0), 10_000);
    give_station_drones(&universe, &mut spatial, demander_seg, StationId::new(0), 4);

    let dispatch_tick = universe.current_tick() + 3;
    let travel = 3;
    let flight = synthetic_pull_flight(demander_seg, supplier_seg, dispatch_tick, travel, 7);
    spatial.enqueue_flight_events(&universe, &flight);

    // At `dispatch_tick` the drone has only just left home — it has NOT reached
    // the far supplier, so the supplier stock is still intact (pre-P2c this
    // would already be debited).
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        50,
        "PULL supplier stock intact at dispatch_tick — pickup is at arrival, not dispatch",
    );
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        7,
        "supplier reservation still held across the flight to the supplier",
    );

    // By `dst_arrival_tick` the drone has reached the supplier and the withdraw
    // fires — the stock is debited.
    while universe.current_tick() < flight.dst_arrival_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        43,
        "PULL supplier withdraw applied at dst_arrival_tick (50 - 7)",
    );
}

/// P2a (PULL): a PULL flight reserves a still-ITEM_A supplier, the supplier is
/// re-typed ITEM_A→ITEM_B before the drone arrives, so the withdraw bounces at
/// `dst_arrival_tick`. The react recovers the demander (= owner/home = `src`)
/// and sweeps the paired pending home `PortDeposit` (at `return_tick`), so no
/// phantom lands; the supplier is untouched and the total is conserved.
#[test]
fn pull_withdraw_bounce_sweeps_home_deposit_conserved() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _cid) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);
    bump_station_energy(&universe, demander_seg, StationId::new(0), 10_000);
    give_station_drones(&universe, &mut spatial, demander_seg, StationId::new(0), 4);

    let supplier_pre = station_item_count(&universe, supplier_seg, StationId::new(0));
    let demander_pre = station_item_count(&universe, demander_seg, StationId::new(0));
    let total_pre = supplier_pre + demander_pre;

    let dispatch_tick = universe.current_tick() + 3;
    let travel = 3;
    let flight = synthetic_pull_flight(demander_seg, supplier_seg, dispatch_tick, travel, 7);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        7,
        "PULL flight reserved 7 against the still-ITEM_A supplier",
    );

    // Re-type the supplier ITEM_A→ITEM_B AFTER enqueue but BEFORE the drone
    // arrives (the withdraw fires at dst_arrival_tick = dispatch + 3).
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(ITEM_B));
    spatial
        .commit_segment_batch_paired_scheduled(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();

    // Tick past the return (home deposit) tick: the withdraw bounces at
    // arrival, the react sweeps the home deposit, and nothing lands.
    while universe.current_tick() < flight.return_tick + 2 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        supplier_pre,
        "supplier stock untouched — cross-item withdraw bounced (no type-blind drain)",
    );
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        0,
        "stale outgoing reservation released on bounce — no capacity leak",
    );
    assert_eq!(
        station_item_count(&universe, demander_seg, StationId::new(0)),
        demander_pre,
        "home deposit swept — no phantom cargo fabricated at the demander/home",
    );
    let total_post = station_item_count(&universe, supplier_seg, StationId::new(0))
        + station_item_count(&universe, demander_seg, StationId::new(0));
    assert_eq!(
        total_post, total_pre,
        "conservation: nothing withdrawn + nothing deposited ⇒ total unchanged",
    );
}
