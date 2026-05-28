//! Integration tests for #119 + C1 follow-up — station-slot reuse ABA defense.
//!
//! Exercises the reachable apply / cancel-release ABA scenarios:
//! * **Substrate side (#119)**: `T1` (energy cancel-release), `T2`/`T3`/`T4`
//!   (energy/item-deposit/item-withdraw apply) against
//!   [`factory_spatial::segment_spatial_state::apply_core_effect`] and
//!   [`factory_spatial::SpatialSim::cancel`].
//! * **Spatial side (C1 follow-up)**: `TS1` (Dispatch apply) + `TS2` (Return
//!   apply) against [`factory_spatial::segment_spatial_state::apply_scheduler_event`].
//! * **Baseline `T6`**: non-ABA happy path — gen-stamp gate is transparent.
//!
//! Each ABA test removes-and-readds a station at the same `(segment,
//! station_idx)` slot between flight commit and the deferred apply, then
//! asserts that the NEW occupant's row was not corrupted. Pre-load NEW
//! with observable state (seeded reservation, items, or drone count) so
//! the wrong-row mutation is visible in non-sanity release builds (per
//! codex DIFF-GO amendments for #119 T1 and #C1 TS1/TS2).
//!
//! Reachability per the design's §7.3 timing-aware matrix: every queued
//! substrate / spatial effect can fire BEFORE the matching cancel sweep
//! when `dispatch_tick` / `dst_arrival_tick` lies between `T_removal` and
//! `T_removal + drone_apply_delay`. The cancel-mask coverage matrix
//! does NOT prove apply-side unreachability.
//!
//! Negative-control protocol (manual): each `is_valid + generation` check
//! in the production code can be reverted (a one-line change per site)
//! to confirm the matching test FAILS with the check removed. There is
//! NO automated T5 — the negative control is a procedural check by the
//! reviewer / committer. The revert sites:
//!  - `apply_core_effect`'s three arms in `segment_spatial_state.rs`
//!    (covers T1-T4).
//!  - `apply_scheduler_event`'s `Dispatch` + `Return` arms in
//!    `segment_spatial_state.rs` (covers TS1-TS2).
//!  - `SpatialSim::cancel`'s swept-Vec loop in `sim.rs` (covers T1).

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage};
use factory_core::production::FactoryArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, StationSpec};
use factory_core::world::segment::Segment;
use factory_spatial::SpatialSim;
use factory_spatial_types::{
    DroneModeConfig, FlightDirection, FlightDisposition, FlightInfo, GlobalPosition, WorldCoords,
};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerConsumerId, RequestId, SegmentId, StationId,
    StationRef, StationSlotId, TransportMode,
};

const ITEM_A: ItemType = 1;

/// Setup mirrors `tests/power/energy_reservation.rs::setup_supplier_demander`
/// but with explicit `supply_capacity` / `demand_capacity` so tests can
/// pre-load items or assert untouched-ness. Returns the supplier + demander
/// segment ids and the supplier station's `PowerConsumerId` (so tests
/// can read raw buffer state).
fn setup_two_segment_pair(
    supplier_energy: u32,
    supplier_drones: u16,
) -> (Universe, SpatialSim, SegmentId, SegmentId, PowerConsumerId) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let drone_net = spatial.add_drone_network();

    let supplier_seg_id = SegmentId::new(0, 0);
    let supplier_seg = Segment::with_id(
        supplier_seg_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );
    spatial
        .add_segment(&mut universe, world, supplier_seg)
        .unwrap();

    let demander_seg_id = SegmentId::new(1, 0);
    let demander_seg = Segment::with_id(
        demander_seg_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(100, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );
    spatial
        .add_segment(&mut universe, world, demander_seg)
        .unwrap();

    let mut supply_batch = SegmentMutationBatch::new();
    supply_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, false)], cfg)
            .with_energy_buffer_capacity(supplier_energy),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(supplier_drones),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg_id, supply_batch)
        .unwrap()
        .unwrap();

    let mut demand_batch = SegmentMutationBatch::new();
    demand_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::demand(ITEM_A, 100)], cfg),
        coordinates: GlobalPosition::at_origin(100, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(0),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg_id, demand_batch)
        .unwrap()
        .unwrap();

    // Bump the supplier's energy directly to bypass charging.
    let consumer_id = {
        let seg_arc = universe.segment(supplier_seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let supplier_station = StationId::new(0);
        let cid = seg
            .port_state()
            .station_arrays()
            .power_consumer_id(supplier_station);
        seg.power_buffers_mut().add_energy(cid, supplier_energy);
        cid
    };

    (
        universe,
        spatial,
        supplier_seg_id,
        demander_seg_id,
        consumer_id,
    )
}

fn synthetic_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    delivery_offset: u32,
    energy_cost: u32,
    quantity: u16,
    request_idx: u16,
) -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(request_idx as u32),
        request_id: RequestId::from_segment(supplier_seg, request_idx as u32),
        network_id: DroneNetworkId(0),
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + delivery_offset,
        return_tick: dispatch_tick + delivery_offset + 2,
    }
}

/// Re-add a station at the same slot index (= StationId::new(0)) by
/// removing then adding in **two separate paired commits**. The
/// mutation pipeline runs adds BEFORE removes within a single batch
/// (per `mutation.rs:3149` — "before removals so a cascade can't
/// tombstone the station mid-op"), so a single-batch remove+add
/// would tail-append rather than reuse the slot. Splitting into two
/// commits forces the add's freelist pop to find idx 0.
///
/// After this, the slot's `generation` has bumped by 1 (the
/// `SegmentStationArrays::add` reuse branch's
/// `generations[idx].wrapping_add(1)`), and the same idx is now held
/// by a fresh `PowerConsumerId` via the power-buffers freelist.
fn replace_station_at_slot(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    seg_id: SegmentId,
    is_supplier: bool,
    drone_net: DroneNetworkId,
    cfg: factory_types::SlotLimitConfigId,
    energy_capacity: u32,
) {
    // Commit 1: remove only.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_station(StationId::new(0));
        spatial
            .commit_segment_batch_paired(universe, seg_id, batch)
            .unwrap()
            .unwrap();
    }

    // Commit 2: add only. Now the free_list has idx 0; add reuses it.
    let slot_config = if is_supplier {
        StationSlotConfig::supply(ITEM_A, 100, false)
    } else {
        StationSlotConfig::demand(ITEM_A, 100)
    };
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: StationConfig::new(vec![slot_config], cfg)
            .with_energy_buffer_capacity(energy_capacity),
        coordinates: GlobalPosition::at_origin(if is_supplier { 0 } else { 100 }, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(if is_supplier { 8 } else { 0 }),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .unwrap()
        .unwrap();
}

fn supplier_buffer_pair(
    universe: &Universe,
    supplier_seg: SegmentId,
    cid: PowerConsumerId,
) -> (u32, u32) {
    let seg_arc = universe.segment(supplier_seg).unwrap();
    let seg = seg_arc.lock().unwrap();
    let buffers = seg.power_buffers();
    (buffers.buffer_level(cid), buffers.available_energy(cid))
}

fn station_consumer_id(
    universe: &Universe,
    seg_id: SegmentId,
    station_id: StationId,
) -> PowerConsumerId {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .power_consumer_id(station_id)
}

fn station_item_count(universe: &Universe, seg_id: SegmentId, station_id: StationId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station_id)
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

/// Returns the NEW owner's drone reservoir state on the given segment.
/// Used by TS1/TS2 (C1 follow-up to #119) to verify that ABA-skipped
/// Dispatch/Return events leave NEW's reservoir untouched.
fn station_drone_state(
    spatial: &SpatialSim,
    seg_id: SegmentId,
    station_id: StationId,
) -> (u16, u16) {
    let arc = spatial.segment_spatial(seg_id).expect("segment spatial");
    let s = arc.lock().expect("spatial lock");
    let idx = s.station_index();
    (
        idx.available_drones(station_id),
        idx.in_flight_drones_for_mode(station_id, TransportMode::Local),
    )
}

// =============================================================================
// T1 — Energy cancel-release ABA (the canonical #118 deferred hazard)
// =============================================================================

/// T1: Cancel-release on a re-keyed owner station MUST NOT release
/// energy from the NEW occupant's reservation row.
///
/// Sequence:
///   t=T0  enqueue_flight_events(flight_A, dispatch_tick=T0+5, qty=400)
///         → reserves 400 J on OLD owner row.
///   t=T0  remove + add owner station at same slot (paired commit)
///         → OLD's reserved_energy zeroed at tombstone; NEW gets fresh
///           PowerConsumerId with reserved_energy=0, capacity=5000.
///   t=T0  bump NEW's buffer to 5000 J + take a 300 J reservation against
///         a SECOND synthetic flight on NEW → NEW.reserved_energy=300.
///   t=T0  queue_cancel(OwnerKilledOutbound) on flight_A with
///         apply_at_tick=T0+1 → cancel will fire BEFORE flight_A's
///         dispatch_tick (T0+5).
///   t=T0+1  tick → cancel sweeps flight_A's unfired PortEnergyWithdraw;
///           release-loop runs.
///   ASSERT: NEW owner's reserved_energy == 300 (UNCHANGED).
///
/// **Codex DIFF-GO amendment**: the seeded 300 J reservation makes the
/// wrong-row mutation observable in non-sanity builds too — without the
/// seed, `release_energy_reservation(NEW, 400)` saturates from 0 to 0
/// and the post-check passes regardless of the gen-check. With the seed,
/// the pre-fix saturating-sub would drop NEW from 300 → 0 (clamped),
/// distinguishing the bug from the gen-check skip in any build mode.
#[test]
fn t1_energy_cancel_release_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _old_cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let flight_a = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 1, 1);
    spatial.enqueue_flight_events(&universe, &flight_a);

    // ABA: replace owner station at same slot. NEW gets a fresh
    // PowerConsumerId; OLD's reserved_energy was zeroed at tombstone.
    // NEW capacity = 5000 J so we have headroom for the seeded reservation.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
        5000,
    );
    let new_cid = station_consumer_id(&universe, supplier_seg, StationId::new(0));

    // Pre-cancel sanity: NEW row has zero reservation, energy = 0 (the
    // setup's add_energy hit OLD's now-tombstoned row).
    let (new_buffer, new_avail) = supplier_buffer_pair(&universe, supplier_seg, new_cid);
    assert_eq!(
        (new_buffer, new_avail),
        (0, 0),
        "NEW owner starts with zero buffer and zero reserve",
    );

    // Seed NEW with energy + a real reservation of 300 J against a
    // second synthetic flight. This makes the wrong-row cancel-release
    // visible in non-sanity builds: a pre-fix saturating-sub of 400 J
    // would drop NEW's reservation from 300 → 0 (clamped). With the
    // gen-check, NEW's reservation stays at 300.
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffers_mut().add_energy(new_cid, 5000);
    }
    let flight_b = synthetic_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick + 100,
        2,
        300,
        1,
        2,
    );
    spatial.enqueue_flight_events(&universe, &flight_b);

    let (seeded_buffer, seeded_avail) = supplier_buffer_pair(&universe, supplier_seg, new_cid);
    assert_eq!(
        (seeded_buffer, seeded_avail),
        (5000, 4700),
        "NEW owner has buffer=5000, reserved=300 after second-flight enqueue",
    );

    // Queue a cancel for flight_A BEFORE its dispatch_tick.
    let cancel_apply_tick = current + 1;
    spatial.queue_cancel(factory_core::drone::effect::CancelOp {
        correlation: flight_a.request_id,
        network_id: flight_a.network_id,
        flight_id: flight_a.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: cancel_apply_tick,
        flight: Some(factory_core::drone::effect::CancelFlightRef {
            src_segment: supplier_seg,
            dst_segment: demander_seg,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
        }),
    });

    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }

    // Post-cancel: NEW owner's reservation row must be untouched
    // (still 5000 J buffer, 300 J reserved → 4700 J available).
    // Pre-fix wrong-row debit would have saturating-subbed NEW's
    // reservation by 400 J, leaving it at 0 (clamped), and made
    // available equal to buffer (5000).
    let (post_buffer, post_avail) = supplier_buffer_pair(&universe, supplier_seg, new_cid);
    assert_eq!(
        (post_buffer, post_avail),
        (5000, 4700),
        "NEW owner reservation untouched after cancel-release with gen-check \
         (pre-fix would drop reservation from 300 → 0 via saturating-sub)",
    );
}

// =============================================================================
// T2 — Energy apply ABA (substrate fires BEFORE cancel sweep)
// =============================================================================

/// T2: Substrate `PortEnergyWithdraw` apply on a re-keyed owner station
/// MUST NOT debit NEW's energy/reservation row.
///
/// Sequence:
///   t=T0  enqueue_flight_events(flight, dispatch_tick=T0+1)
///         → reserves energy on OLD owner row.
///   t=T0  remove + add owner station (same slot).
///   t=T0+1  tick → substrate PortEnergyWithdraw at dispatch_tick fires
///           BEFORE any cancel (none queued in this test).
///   ASSERT: NEW owner's energy_buffers + reserved_energy untouched.
#[test]
fn t2_energy_apply_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _old_cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 1, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace owner station before dispatch fires.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
        2000,
    );
    let new_cid = station_consumer_id(&universe, supplier_seg, StationId::new(0));

    // Pre-load NEW with some energy so an unprotected consume_amount
    // would visibly subtract from it.
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffers_mut().add_energy(new_cid, 1500);
    }
    let (new_buffer_pre, new_avail_pre) = supplier_buffer_pair(&universe, supplier_seg, new_cid);
    assert_eq!(
        (new_buffer_pre, new_avail_pre),
        (1500, 1500),
        "NEW owner has 1500 J pre-apply, zero reservation",
    );

    // Tick through dispatch — substrate apply fires; gen-check should
    // skip the consume_amount on the re-keyed station.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }

    let (post_buffer, post_avail) = supplier_buffer_pair(&universe, supplier_seg, new_cid);
    assert_eq!(
        (post_buffer, post_avail),
        (1500, 1500),
        "NEW owner's energy untouched after substrate PortEnergyWithdraw skipped on ABA",
    );
}

// =============================================================================
// T3 — Item deposit ABA (demander side, substrate fires BEFORE cancel sweep)
// =============================================================================

/// T3: Substrate `PortDeposit` apply on a re-keyed demander station MUST
/// NOT add items into NEW demander's slot.
///
/// Sequence:
///   t=T0  enqueue_flight_events(Push flight, dst_arrival_tick=T0+3)
///   t=T0  remove + add demander station (same slot).
///   t=T0+3  tick → PortDeposit fires; gen-check should skip.
///   ASSERT: NEW demander's item_count[0] == 0.
#[test]
fn t3_item_deposit_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    // delivery_offset = 1 → dst_arrival_tick = dispatch_tick + 1 = T0+3.
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 1, 200, 7, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace demander station before dst_arrival_tick.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        demander_seg,
        /*is_supplier=*/ false,
        drone_net,
        cfg,
        0, // demand station: no energy capacity needed
    );

    // Tick past dst_arrival_tick.
    while universe.current_tick() < flight.dst_arrival_tick + 1 {
        spatial.tick(&mut universe);
    }

    let demander_items = station_item_count(&universe, demander_seg, StationId::new(0));
    assert_eq!(
        demander_items, 0,
        "NEW demander's slot count unchanged after PortDeposit skipped on ABA",
    );
}

// =============================================================================
// T4 — Item withdraw ABA (supplier side, substrate fires BEFORE cancel sweep)
// =============================================================================

/// T4: Substrate `PortWithdraw` apply on a re-keyed supplier station MUST
/// NOT remove items from NEW supplier's slot.
///
/// Pre-load NEW supplier with 50 items so an unprotected `remove_items`
/// would visibly subtract from it. Without the gen-check, `remove_items(NEW,
/// 0, 7)` would saturating-sub down to 43; with the gen-check the call is
/// skipped and the count stays at 50.
#[test]
fn t4_item_withdraw_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 1, 200, 7, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace supplier station before dispatch_tick.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
        2000,
    );

    // Pre-load NEW supplier's slot 0 with 50 items so a wrong-row
    // `remove_items` is observable.
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut().station_arrays_mut().add_items(
            StationId::new(0),
            StationSlotId(0),
            50,
        );
    }
    let pre_count = station_item_count(&universe, supplier_seg, StationId::new(0));
    assert_eq!(pre_count, 50, "NEW supplier pre-loaded with 50 items");

    // Tick past dispatch_tick.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }

    let post_count = station_item_count(&universe, supplier_seg, StationId::new(0));
    assert_eq!(
        post_count, 50,
        "NEW supplier slot unchanged after PortWithdraw skipped on ABA",
    );
}

// =============================================================================
// T6 — Non-ABA baseline (gen-stamp gate is transparent on happy path)
// =============================================================================

/// T6: Without ABA, the gen-stamp gate MUST be transparent — every queued
/// substrate effect applies / cancels exactly as pre-#119.
///
/// Tick a synthetic Push flight through dispatch_tick, then assert the
/// supplier was debited (PortWithdraw + PortEnergyWithdraw fired) and the
/// demander received items at dst_arrival_tick (PortDeposit fired).
#[test]
fn t6_no_aba_baseline_substrate_fires_normally() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, cid) =
        setup_two_segment_pair(2000, 8);

    // Pre-load supplier slot 0 with 100 items so the withdraw is visible.
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut().station_arrays_mut().add_items(
            StationId::new(0),
            StationSlotId(0),
            100,
        );
    }

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 7, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Tick through dispatch + delivery.
    while universe.current_tick() < flight.dst_arrival_tick + 1 {
        spatial.tick(&mut universe);
    }

    // Supplier: -7 items, -400 J.
    let supplier_count = station_item_count(&universe, supplier_seg, StationId::new(0));
    assert_eq!(supplier_count, 93, "supplier debited 7 items");
    let (post_buffer, post_avail) = supplier_buffer_pair(&universe, supplier_seg, cid);
    assert_eq!(
        (post_buffer, post_avail),
        (1600, 1600),
        "supplier energy debited 400 J (no reservation outstanding)",
    );

    // Demander: +7 items.
    let demander_count = station_item_count(&universe, demander_seg, StationId::new(0));
    assert_eq!(demander_count, 7, "demander received 7 items");
}

// =============================================================================
// TS1 — Spatial Dispatch ABA (C1 follow-up to #119)
// =============================================================================

/// TS1: Spatial `SchedulerEventKind::Dispatch` apply on a re-keyed owner
/// station MUST NOT decrement NEW owner's drone reservoir.
///
/// Sequence:
///   t=T0  enqueue_flight_events(flight, dispatch_tick=T0+2)
///         → enqueues Dispatch event at dispatch_tick on OLD owner segment,
///           stamped with OLD's station_generation.
///   t=T0  remove + add owner station (same slot).
///         → NEW owner has fresh drone reservoir.
///   t=T0+2  tick → Dispatch event fires BEFORE any cancel (none queued).
///   ASSERT: NEW owner's available_drones unchanged from initial (8).
///
/// Pre-fix the gen-check, the unprotected `dispatch_drone_for_mode(NEW_id, mode)`
/// would decrement NEW's available_drones from 8 → 7 — clearly observable
/// in non-sanity builds (codex DESIGN-GO amendment 4).
#[test]
fn ts1_spatial_dispatch_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _old_cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 1, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace owner station before dispatch fires.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
        2000,
    );

    // Pre-condition: NEW owner has 8 drones (set by replace_station_at_slot
    // via DroneModeConfig::new(8) for is_supplier=true).
    let (pre_available, pre_in_flight) =
        station_drone_state(&spatial, supplier_seg, StationId::new(0));
    assert_eq!(
        (pre_available, pre_in_flight),
        (8, 0),
        "NEW owner reservoir starts at 8 available, 0 in-flight",
    );

    // Tick through dispatch — Dispatch event fires; gen-check should
    // skip the reservoir decrement on the re-keyed station.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }

    let (post_available, post_in_flight) =
        station_drone_state(&spatial, supplier_seg, StationId::new(0));
    assert_eq!(
        (post_available, post_in_flight),
        (8, 0),
        "NEW owner reservoir untouched after Dispatch skipped on ABA \
         (pre-fix would decrement available from 8 → 7)",
    );
}

// =============================================================================
// TS2 — Spatial Return ABA (C1 follow-up to #119)
// =============================================================================

/// TS2: Spatial `SchedulerEventKind::Return` apply on a re-keyed owner
/// station MUST NOT increment NEW owner's drone reservoir (or wake it).
///
/// Sequence:
///   t=T0  enqueue_flight_events(flight, return_tick=T0+8)
///         → enqueues Return event at return_tick on OLD owner segment,
///           stamped with OLD's station_generation.
///   t=T0+1  ALSO dispatches at T0+2; we need owner's reservoir state
///           preserved through dispatch (verified independently — for
///           TS2 we focus on Return only). Use a separate clean flight
///           with future return.
///   t=T0  remove + add owner station (same slot).
///         → NEW owner has fresh drone reservoir (8 drones).
///   t=T0+9  tick → Return event fires BEFORE any cancel.
///   ASSERT: NEW owner's available_drones unchanged (would have incremented
///           from 8 → 9 pre-fix).
///
/// Distinguishing the gen-check skip from the apply: NEW owner starts at
/// available=8. Pre-fix Return would return_drone_for_mode(NEW, mode) →
/// available=9. Post-fix gen-check skips → available stays at 8.
/// Observable in release builds (non-sanity).
#[test]
fn ts2_spatial_return_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _old_cid) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    let current = universe.current_tick();
    // dispatch_tick=T0+2, return_tick=T0+8 (synthetic_flight sets
    // return_tick = dispatch_tick + delivery_offset + 2, so with
    // delivery_offset=4, return_tick = T0+2+4+2 = T0+8).
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 4, 400, 1, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace owner station BEFORE dispatch fires. After this both
    // Dispatch (T0+2) and Return (T0+8) are stamped against the OLD
    // generation; the NEW station has fresh `available_drones = 8`.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
        2000,
    );

    let (pre_available, _) = station_drone_state(&spatial, supplier_seg, StationId::new(0));
    assert_eq!(pre_available, 8, "NEW owner starts with 8 available drones");

    // Tick past return_tick — both Dispatch (T0+2) and Return (T0+8)
    // fire. Both have OLD's stamp; NEW's gen doesn't match → both skip.
    while universe.current_tick() < flight.return_tick + 1 {
        spatial.tick(&mut universe);
    }

    let (post_available, post_in_flight) =
        station_drone_state(&spatial, supplier_seg, StationId::new(0));
    assert_eq!(
        (post_available, post_in_flight),
        (8, 0),
        "NEW owner reservoir untouched after Dispatch + Return both skipped on ABA \
         (pre-fix Return would increment available from 8 → 9)",
    );
}
