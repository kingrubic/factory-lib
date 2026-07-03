//! Integration tests for the station-slot reuse ABA defense.
//!
//! Exercises the reachable apply / cancel-sweep ABA scenarios:
//! * **Substrate side**: `T1` (energy cancel-sweep — since GH #191
//!   energy holds no core reservation, so the cancel lane's energy job
//!   is sweeping the still-queued `PowerBufferDrain` by correlation),
//!   `T2`/`T2b`/`T3`/`T4` (energy-drain owner-gate / energy-drain
//!   buffer-gate / item-deposit / item-withdraw apply) against the
//!   wave-head apply
//!   (`factory_core::world::Segment::apply_due_port_effects`)
//!   and [`factory_drone::SpatialSim::cancel`]. The `PowerBufferDrain`
//!   arm is DOUBLE-gated: the owner-station ABA gate (`station_aba_ok`,
//!   same discipline as the item arms) AND the buffer's own generation
//!   gate (`PowerBufferArrays::drain_checked`) — `T2` isolates the
//!   former (buffer left live), `T2b` the latter (owner left live).
//! * **Spatial side**: `TS1` (Dispatch apply) + `TS2` (Return
//!   apply) against [`factory_drone::segment_spatial_state::apply_scheduler_event`].
//! * **Baseline `T6`**: non-ABA happy path — gen-stamp gates are
//!   transparent, and the whole trip cost leaves the linked buffer at
//!   the dispatch wave head (charge moves ONLY there).
//!
//! Each ABA test removes-and-readds a station (or, `T2b`, a power
//! buffer) at the same slot between flight commit and the deferred
//! apply, then asserts that the NEW occupant's row was not corrupted.
//! Pre-load NEW with observable state (seeded charge, items, or drone
//! count) so the wrong-row mutation is visible in non-sanity release
//! builds.
//!
//! Reachability: every queued substrate / spatial effect can fire BEFORE
//! the matching cancel sweep
//! when `dispatch_tick` / `dst_arrival_tick` lies between `T_removal` and
//! `T_removal + drone_pipeline_delay`. The cancel-mask coverage matrix
//! does NOT prove apply-side unreachability.
//!
//! Negative-control protocol (manual): each `is_valid + generation` check
//! in the production code can be reverted (a one-line change per site)
//! to confirm the matching test FAILS with the check removed. There is
//! NO automated T5 — the negative control is a procedural check by the
//! reviewer / committer. The revert sites:
//!  - `Segment::apply_due_port_effects`'s three queued arms in
//!    `factory-core/src/world/segment.rs` (covers T2-T4; the
//!    `PowerBufferDrain` arm's two gates are `T2`/`T2b`).
//!  - `apply_scheduler_event`'s `Dispatch` + `Return` arms in
//!    `segment_spatial_state.rs` (covers TS1-TS2).
//!  - `SpatialSim::cancel`'s swept-Vec loop in `sim.rs` (covers T1).

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, StationSpec};
use factory_drone::{FlightDirection, FlightDisposition};
use factory_drone::{NetworkOutputs, SpatialSim};
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, PowerBufferGeneration, PowerBufferId, SegmentId, StationId, StationRef,
    StationSlotId, TransportMode,
};

use super::super::common::{
    ITEM_A, ITEM_B, add_linked_power_buffer, buffer_charge, setup_two_segment_pair,
    station_slot_add_items_via_queue, synthetic_flight, synthetic_powered_flight,
};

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
/// `generations[idx].wrapping_add(1)`). Any segment power buffer
/// previously linked as the OLD station's `power_source` (#191)
/// SURVIVES the replacement untouched — the buffer is a segment
/// entity, not station state — while the NEW station starts unlinked.
fn replace_station_at_slot(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    seg_id: SegmentId,
    is_supplier: bool,
    drone_net: DroneNetworkId,
    cfg: factory_types::SlotLimitConfigId,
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
        config: StationConfig::new(vec![slot_config], cfg),
        coordinates: GlobalPosition::at_origin(if is_supplier { 0 } else { 100 }, 0),
        network_id: drone_net,
        local_drones: DroneModeConfig::new(if is_supplier { 8 } else { 0 }),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .unwrap()
        .unwrap();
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

/// Seed a supply slot so a synthetic flight can commit. A flight on
/// an item-less supplier is dropped at the outgoing reserve (the only
/// ingress-time reservation left — energy holds none since #191), so
/// the ABA tests must give the supplier cargo or the flight never
/// enqueues its substrate/spatial effects (the ABA scenario would then
/// be vacuous).
fn seed_supply(universe: &mut Universe, seg: SegmentId, items: u16) {
    station_slot_add_items_via_queue(
        universe,
        StationRef::new(seg, StationId::new(0)),
        StationSlotId(0),
        items,
    );
}

/// Returns slot-0 `reserved_outgoing` for a station (used by T7).
fn station_reserved_outgoing(universe: &Universe, seg_id: SegmentId, station_id: StationId) -> u16 {
    let seg_arc = universe.segment(seg_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    seg.port_state()
        .station_arrays()
        .station_slots(station_id)
        .and_then(|s| s.reserved_outgoing(0))
        .unwrap_or(0)
}

/// Returns the NEW owner's drone reservoir state on the given segment.
/// Used by TS1/TS2 to verify that ABA-skipped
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
        idx.available_drones_for_mode(station_id, TransportMode::Local),
        idx.in_flight_drones_for_mode(station_id, TransportMode::Local),
    )
}

// =============================================================================
// T1 — Energy cancel-sweep across a station-slot reuse
// =============================================================================

/// T1: Cancelling an OLD-station flight sweeps ITS still-queued
/// `PowerBufferDrain` (by correlation) and nothing else — the shared
/// segment buffer keeps its charge, and a co-queued NEW-station
/// flight's drain against the SAME buffer still fires later and debits
/// exactly its own amount.
///
/// Pre-#191 this test guarded the cancel-release path (an ungated
/// wrong-row `release_energy_reservation` could corrupt the NEW
/// occupant's reservation). The reservation column is GONE — committed
/// trip energy is server-private ledger state, and the cancel lane's
/// only core-visible energy job is removing the queued drain. What is
/// left to corrupt is the QUEUE: an over-broad sweep (e.g. keyed by
/// station/buffer instead of correlation) would also kill the NEW
/// flight's drain, visible as flight_B's 300 J never leaving.
///
/// Sequence:
///   t=T0  enqueue_flight_events(flight_A, dispatch=T0+5, cost=400,
///         stamped with the pair buffer) → drain_A queued, OLD owner gen.
///   t=T0  remove + add owner station at same slot → generation bumps;
///         the linked buffer SURVIVES with its 2000 J charge.
///   t=T0  enqueue flight_B (dispatch=T0+7, cost=300, same buffer) →
///         drain_B queued, NEW owner gen.
///   t=T0  queue_cancel(OwnerKilledOutbound, flight_A, apply=T0+1).
///   t=T0+1  cancel sweeps drain_A (unfired — no charge moved).
///   t=T0+5  flight_A's old dispatch tick passes: no 400 J debit.
///   t=T0+7  drain_B fires: exactly 300 J leaves.
#[test]
fn t1_cancel_sweeps_only_the_cancelled_flights_drain() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed OLD supplier so flight_A commits (else dropped at the
    // outgoing reserve → no drain enqueued → vacuous).
    seed_supply(&mut universe, supplier_seg, 100);

    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let flight_a = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight_a);

    // ABA: replace owner station at same slot. The generation bumps;
    // the buffer (a segment entity) keeps its 2000 J.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
    );

    // Seed the NEW supplier and commit flight_B against the same
    // buffer: its drain (NEW owner gen + live buffer gen) is the
    // observable an over-broad sweep would destroy.
    seed_supply(&mut universe, supplier_seg, 50);
    let flight_b = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick + 2,
        2,
        300,
        1,
        2,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight_b);
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "two committed drains queued, zero charge moved (#191: charge moves \
         only at drain-apply)",
    );

    // Queue a cancel for flight_A BEFORE its dispatch_tick.
    let cancel_apply_tick = current + 1;
    spatial.queue_cancel(factory_drone::CancelOp {
        correlation: flight_a.request_id,
        network_id: flight_a.network_id,
        flight_id: flight_a.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: cancel_apply_tick,
        flight: Some(factory_drone::CancelFlightRef {
            src_segment: supplier_seg,
            dst_segment: demander_seg,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    });

    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "the swept (unfired) drain_A moved no charge",
    );

    // Past flight_A's old dispatch tick: the swept drain must not fire.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "no 400 J debit at flight_A's dispatch tick — its drain was swept",
    );

    // Past flight_B's dispatch tick: ITS drain (untouched by the
    // correlation-keyed sweep) debits exactly 300 J.
    while universe.current_tick() < dispatch_tick + 3 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1700,
        "flight_B's drain survived the sweep and debited exactly its 300 J \
         (an over-broad sweep keyed on the station/buffer would have killed it)",
    );
}

// =============================================================================
// T2 — Energy-drain OWNER-gate ABA (substrate fires BEFORE cancel sweep)
// =============================================================================

/// T2: A `PowerBufferDrain` whose OWNER station was removed-and-reused
/// MUST NOT debit the (still-live) buffer.
///
/// Isolates the owner-station half of the drain's double gate: the
/// station replacement bumps the station generation but leaves the
/// buffer untouched, so `drain_checked`'s buffer-generation gate WOULD
/// pass — only `station_aba_ok(owner, owner_generation)` stands between
/// the killed flight's drain and the charge. (The #119 discipline: a
/// removed owner's future-stamped cancel can lose the race to the
/// dispatch-tick drain; the owner gate no-ops it.)
///
/// Sequence:
///   t=T0  enqueue_flight_events(powered flight, dispatch=T0+2, cost=400)
///         → drain queued, stamped with OLD owner generation + the live
///           buffer claim.
///   t=T0  remove + add owner station (same slot) → generation bumps;
///         the buffer keeps its 2000 J.
///   t=T0+2  tick → the drain fires BEFORE any cancel (none queued).
///   ASSERT: buffer charge == 2000 (unchanged).
#[test]
fn t2_drain_skipped_on_owner_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed the supplier so the flight commits (else dropped at the
    // outgoing reserve → the ABA scenario would be vacuous).
    seed_supply(&mut universe, supplier_seg, 100);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA: replace owner station before dispatch fires. The buffer
    // survives fully charged — an ungated (or owner-ungated) drain
    // would visibly debit it.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "the linked buffer survives the station replacement fully charged",
    );

    // Tick through dispatch — the drain fires; the owner gate should
    // skip it on the re-keyed station even though the buffer gate
    // would pass.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }

    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "buffer untouched: the OLD-stamped PowerBufferDrain ABA-skips on the \
         owner-station gate (the buffer's own generation gate alone would \
         have let the 400 J debit through)",
    );
}

// =============================================================================
// T2b — Energy-drain BUFFER-gate ABA (removed-and-reused power buffer)
// =============================================================================

/// T2b: A `PowerBufferDrain` whose BUFFER was removed-and-reused MUST
/// NOT debit the reused row — the buffer-generation half of the double
/// gate (`PowerBufferArrays::drain_checked`), isolated by leaving the
/// owner station alive so `station_aba_ok` passes.
///
/// Sequence:
///   t=T0  enqueue_flight_events(powered flight, dispatch=T0+2, cost=400)
///         → drain queued, stamped with the live owner generation + the
///           ORIGINAL buffer's (id, generation) claim.
///   t=T0  remove the buffer, then add a new one (two paired commits so
///         the freelist reuses the row) → same `PowerBufferId`, bumped
///         `PowerBufferGeneration`; seed the reused row with 1500 J so a
///         wrong-generation debit is observable in any build mode.
///   t=T0+2  tick → the drain fires; `drain_checked` must no-op on the
///           stale buffer generation.
///   ASSERT: reused buffer's charge == 1500 (unchanged).
#[test]
fn t2b_drain_skipped_on_buffer_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);

    // Seed the supplier so the flight commits (else dropped at the
    // outgoing reserve → vacuous).
    seed_supply(&mut universe, supplier_seg, 100);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // ABA the BUFFER: remove, then re-add in a separate commit so the
    // freelist reuses the same row with a bumped generation. (Same
    // two-commit discipline as `replace_station_at_slot` — a single
    // batch runs adds before removes and would tail-append.)
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_power_buffer(power_source.0);
        spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
    }
    let reused: (PowerBufferId, PowerBufferGeneration) = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_power_buffer(2000, 0);
        let cr = spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
        cr.added_power_buffers[0].expect("power-buffer adds are infallible")
    };
    assert_eq!(
        reused.0, power_source.0,
        "fixture teeth: the re-add must reuse the removed buffer's row",
    );
    assert_ne!(
        reused.1, power_source.1,
        "fixture teeth: the reused row must carry a bumped generation",
    );

    // Seed the reused row so a wrong-generation debit is observable.
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffer_arrays_mut().add_charge(reused.0, 1500);
    }

    // Tick through dispatch — the drain fires with the live owner
    // stamp; only the stale buffer generation stops it.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }

    assert_eq!(
        buffer_charge(&universe, supplier_seg, reused.0),
        1500,
        "reused buffer untouched: drain_checked no-ops on the stale buffer \
         generation (an ungated debit would have dropped 1500 → 1100)",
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
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed the (un-replaced) supplier so the flight commits and its
    // PortDeposit is enqueued (else dropped → vacuous ABA).
    seed_supply(&mut universe, supplier_seg, 100);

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
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed OLD supplier so the flight commits and its PortWithdraw is
    // enqueued (the OLD-stamped Withdraw is what must ABA-skip NEW below).
    seed_supply(&mut universe, supplier_seg, 100);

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

/// T6: Without ABA, the gen-stamp gates MUST be transparent — every queued
/// substrate effect applies / cancels exactly as if no gate existed.
///
/// Tick a synthetic powered Push flight through dispatch_tick, then assert
/// the supplier was debited (PortWithdraw fired), the linked buffer lost
/// EXACTLY `energy_cost` at the dispatch wave head — and not a tick
/// earlier (#191: commit moves no charge; the whole cost leaves at the
/// dispatch-apply) — and the demander received items at dst_arrival_tick
/// (PortDeposit fired).
#[test]
fn t6_no_aba_baseline_substrate_fires_normally() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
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
    let flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        7,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "flight commit moves no charge (#191: no core reservation)",
    );

    // Tick up to (but not through) dispatch_tick: still no debit.
    while universe.current_tick() < dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "charge unchanged the tick before dispatch",
    );

    // The tick that processes dispatch_tick: the drain applies at the
    // wave head and the WHOLE cost leaves at once.
    spatial.tick(&mut universe);
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1600,
        "exactly energy_cost (400 J) left the buffer at the dispatch wave head",
    );

    // Tick through delivery.
    while universe.current_tick() < flight.dst_arrival_tick + 1 {
        spatial.tick(&mut universe);
    }

    // Supplier: -7 items; buffer stays at 1600 (single drain).
    let supplier_count = station_item_count(&universe, supplier_seg, StationId::new(0));
    assert_eq!(supplier_count, 93, "supplier debited 7 items");
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1600,
        "no further debit after the single dispatch-tick drain",
    );

    // Demander: +7 items.
    let demander_count = station_item_count(&universe, demander_seg, StationId::new(0));
    assert_eq!(demander_count, 7, "demander received 7 items");
}

// =============================================================================
// TS1 — Spatial Dispatch ABA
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
/// Without the gen-check, the unprotected `dispatch_drone_for_mode(NEW_id, mode)`
/// would decrement NEW's available_drones from 8 → 7 — clearly observable
/// in non-sanity builds.
#[test]
fn ts1_spatial_dispatch_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed OLD supplier so the flight commits and enqueues its
    // Dispatch event (else dropped at the outgoing reserve → vacuous ABA).
    seed_supply(&mut universe, supplier_seg, 100);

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
         (an ungated apply would decrement available from 8 → 7)",
    );
}

// =============================================================================
// TS2 — Spatial Return ABA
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
///   ASSERT: NEW owner's available_drones unchanged (an ungated apply
///           would have incremented from 8 → 9).
///
/// Distinguishing the gen-check skip from the apply: NEW owner starts at
/// available=8. An ungated Return would return_drone_for_mode(NEW, mode) →
/// available=9. The gen-check skips → available stays at 8.
/// Observable in release builds (non-sanity).
#[test]
fn ts2_spatial_return_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed OLD supplier so the flight commits and enqueues its
    // Return event (else dropped at the outgoing reserve → vacuous ABA).
    seed_supply(&mut universe, supplier_seg, 100);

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
         (an ungated Return would increment available from 8 → 9)",
    );
}

// =============================================================================
// M1–M4 — validate-then-act pre-pass: malformed-FlightInfo
// rejection. A flight referencing a dead (tombstoned-in-bounds) or OOB
// station at commit MUST be rejected WHOLESALE — no substrate/spatial
// enqueue (in particular no queued `PowerBufferDrain`), no
// `active_flights` upsert, no stamp — by
// BOTH ingress paths (`enqueue_flight_events` per-flight/client +
// `enqueue_outputs` batched/server), before the outgoing reserve / the
// server's power commit gate run. Since #191 there is no ingress-time
// energy reservation to orphan; the no-orphan observable is that NO
// drain ever FIRES — the owner's buffer keeps full charge after the
// rejected flight's dispatch tick passes. One case per
// `target_station_for` target
// (owner/energy, supplier `Withdraw`, demander `Deposit`), covering both
// the tombstoned and OOB flavors. The tombstoned cases are the
// crux: a bounds-only check (`generation()` returns `Some` for a
// tombstoned-in-bounds slot) would NOT reject them;
// `is_valid` (bounds AND alive) does.
// =============================================================================

/// Runs a malformed-flight ingress call `f` and asserts the pre-pass
/// behavior in BOTH build modes (keyed on `cfg!(debug_assertions)`, the
/// same flag that controls whether `debug_assert!` fires):
///
/// - debug — the `debug_assert!(false)` tripwire fires (panics loudly so a
///   real scheduler/wire bug surfaces in dev).
/// - release — graceful rejection (no panic); the fail-soft production
///   contract. This is the "no panic in release" assertion.
///
/// The panic hook is suppressed across the call so the intentional debug
/// panic doesn't spam test output; it is restored immediately after. The
/// pre-pass releases every segment lock before the `debug_assert!` fires
/// (the validity helper returns first), so the caught panic leaves no
/// poisoned `Mutex`. Callers separately assert NO partial reservation.
fn assert_ingress_rejects(label: &str, f: impl FnOnce()) {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    std::panic::set_hook(prev);
    if cfg!(debug_assertions) {
        assert!(
            res.is_err(),
            "{label}: pre-pass debug_assert should fire on a malformed flight in debug builds",
        );
    } else {
        assert!(
            res.is_ok(),
            "{label}: pre-pass must reject a malformed flight gracefully \
             (no panic) in release builds",
        );
    }
}

/// Re-locks both segments to assert neither `Mutex` was poisoned by the
/// pre-pass `debug_assert!`. `flight_substrate_targets_valid`
/// must DROP its segment guard before the assert fires; if a regression
/// reintroduced an assert-while-locked, the segment lock would poison and
/// these `.lock().unwrap()`s would panic — so each M-test below proves the
/// second ingress path was rejected by its OWN pre-pass, not by a swallowed
/// poisoned-lock panic from the first path.
fn assert_segments_unpoisoned(universe: &Universe, supplier: SegmentId, demander: SegmentId) {
    // `.lock().unwrap()` panics on a poisoned mutex; acquire + immediately
    // release each to prove neither was poisoned.
    drop(universe.segment(supplier).unwrap().lock().unwrap());
    drop(universe.segment(demander).unwrap().lock().unwrap());
}

/// Removes the station at slot 0 on `seg_id` (tombstone, in-bounds) via a
/// single paired commit — the dead-station fixture for M3.
fn remove_station_at_slot0(universe: &mut Universe, spatial: &mut SpatialSim, seg_id: SegmentId) {
    let mut batch = SegmentMutationBatch::new();
    batch.remove_station(StationId::new(0));
    spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .unwrap()
        .unwrap();
}

/// M1 — invalid OWNER / energy station (OOB src). The flight's owner
/// (`flight.src` — the trip-energy payer and the `Dispatch`/`Return`
/// target) is out of bounds. The pre-pass must reject the whole flight
/// before anything enqueues.
#[test]
fn m1_reject_oob_owner_both_paths() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let dispatch_tick = universe.current_tick() + 5;
    let mut flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 1, 1);
    // OOB owner: slot 999 was never allocated on the supplier segment.
    flight.src.local = StationId::new(999);

    assert_ingress_rejects("m1/flight_events (OOB owner)", || {
        spatial.enqueue_flight_events(&universe, &flight);
    });
    assert_ingress_rejects("m1/enqueue_outputs (OOB owner)", || {
        spatial.enqueue_outputs(
            &universe,
            &mut NetworkOutputs {
                flights: vec![flight],
                ..Default::default()
            },
        );
    });

    // The live demander (dst, slot 0) is never touched — tick past the
    // would-be delivery to prove no Deposit leaked from the rejected
    // flight into the effect queue.
    while universe.current_tick() < flight.dst_arrival_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, demander_seg, StationId::new(0)),
        0,
        "live demander untouched after OOB-owner flight rejected by both paths",
    );
    assert_segments_unpoisoned(&universe, supplier_seg, demander_seg);
}

/// M2 — invalid SUPPLIER (`Withdraw` target), owner ALIVE. A PULL flight
/// routes its `Withdraw` to `dst`; with `dst` OOB and `src` (owner) live,
/// the pre-pass must still reject the WHOLE flight WITHOUT queueing the
/// owner's trip-energy drain (no orphaned energy work). The flight
/// carries a live committed power stamp, so a leaked enqueue WOULD
/// debit the owner's buffer at dispatch — ticking past the dispatch
/// tick with the charge unchanged is the no-orphan proof.
#[test]
fn m2_reject_oob_supplier_pull_no_orphan() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);
    let dispatch_tick = universe.current_tick() + 5;
    let mut flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );
    // PULL: owner = src (alive), supplier = dst (Withdraw), demander = src.
    flight.direction = FlightDirection::Pull;
    // OOB supplier (the PULL `Withdraw` target).
    flight.dst.local = StationId::new(999);

    assert_ingress_rejects("m2/flight_events (OOB supplier, owner live)", || {
        spatial.enqueue_flight_events(&universe, &flight);
    });
    assert_ingress_rejects("m2/enqueue_outputs (OOB supplier, owner live)", || {
        spatial.enqueue_outputs(
            &universe,
            &mut NetworkOutputs {
                flights: vec![flight],
                ..Default::default()
            },
        );
    });

    // Owner (src) is live with a linked, charged buffer, but neither
    // path may have queued the drain — past the dispatch tick the
    // charge must be untouched (#191: there is no ingress-time
    // reservation to observe; a leaked drain would fire here).
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "owner buffer untouched after both paths rejected — no orphaned drain \
         fired at the dispatch tick",
    );
    assert_segments_unpoisoned(&universe, supplier_seg, demander_seg);
}

/// M3 — invalid DEMANDER (`Deposit` target) via TOMBSTONE, owner ALIVE.
/// The tombstone crux: the demander slot is removed (tombstoned, still
/// in-bounds), so a bounds-only `generation()` lookup would return
/// `Some` and NOT reject — `is_valid` (bounds AND alive) does. The live
/// owner's buffer must stay untouched past the dispatch tick (no
/// orphaned drain — the #191 no-orphan observable).
#[test]
fn m3_reject_tombstoned_demander_push_no_orphan() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);
    // Tombstone the demander's slot 0 (in-bounds, dead).
    remove_station_at_slot0(&mut universe, &mut spatial, demander_seg);

    let dispatch_tick = universe.current_tick() + 5;
    // PUSH: owner = src (alive), supplier = src (alive), demander = dst (dead).
    let flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );

    assert_ingress_rejects("m3/flight_events (tombstoned demander)", || {
        spatial.enqueue_flight_events(&universe, &flight);
    });
    assert_ingress_rejects("m3/enqueue_outputs (tombstoned demander)", || {
        spatial.enqueue_outputs(
            &universe,
            &mut NetworkOutputs {
                flights: vec![flight],
                ..Default::default()
            },
        );
    });

    // No orphaned energy work from either path: past the dispatch tick
    // the live owner's buffer keeps its full charge (a leaked drain —
    // live owner stamp, live buffer stamp — would have debited 400 J).
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "owner buffer untouched after both paths rejected on the tombstoned demander \
         (is_valid catches the tombstone the bounds-only generation() lookup would miss)",
    );
    assert_segments_unpoisoned(&universe, supplier_seg, demander_seg);
}

/// M4 — invalid DEMANDER (`Deposit` target) via OOB, owner ALIVE. The OOB
/// flavor of M3: a PUSH flight whose `dst` slot index is out of bounds.
/// Same no-orphan guarantee (charge unchanged past the dispatch tick).
#[test]
fn m4_reject_oob_demander_push_no_orphan() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_two_segment_pair(2000, 8);
    let dispatch_tick = universe.current_tick() + 5;
    let mut flight = synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        400,
        1,
        1,
        power_source,
    );
    // OOB demander (the PUSH `Deposit` target).
    flight.dst.local = StationId::new(999);

    assert_ingress_rejects("m4/flight_events (OOB demander)", || {
        spatial.enqueue_flight_events(&universe, &flight);
    });
    assert_ingress_rejects("m4/enqueue_outputs (OOB demander)", || {
        spatial.enqueue_outputs(
            &universe,
            &mut NetworkOutputs {
                flights: vec![flight],
                ..Default::default()
            },
        );
    });

    // No orphaned energy work: past the dispatch tick the owner's
    // buffer keeps its full charge.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "owner buffer untouched after both paths rejected — no orphaned drain \
         fired at the dispatch tick",
    );
    assert_segments_unpoisoned(&universe, supplier_seg, demander_seg);
}

// =============================================================================
// C1 — the keystone lockstep proof: post-mutation ingest stamps + queues
// the NEW occupant's effects identically on the server (`enqueue_outputs`)
// and the client (`enqueue_flight_events`).
// =============================================================================

const ABA_ENERGY: u32 = 2000;
const ABA_RESERVE: u32 = 400;
const ABA_QTY: u16 = 7;
const ABA_ITEMS: u16 = 100;

/// Builds a peer (`Universe` + `SpatialSim`) with supplier X (slot 0) +
/// demander, performs the same-tick `[remove X, add@slotX]` slot reuse
/// (two paired commits — the mutation pipeline runs ADDS before REMOVES
/// within a single batch, so forcing slot reuse needs two), links a
/// fresh charged power buffer to the NEW occupant (#191) and re-seeds
/// it with items so a flight whose `src.local == X` can commit and
/// withdraw against it. Returns the pair, segment ids, and NEW's linked
/// `(PowerBufferId, PowerBufferGeneration)` claim. The post-mutation
/// state mirrors what `tick_sim_inner` observes when it ingests AFTER
/// the four mutation-apply families — and what the server observes in
/// `enqueue_outputs` after `execute_tick_impl`.
fn build_reused_supplier_peer() -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _old_power_source) =
        setup_two_segment_pair(ABA_ENERGY, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
    );
    let power_source = add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        supplier_seg,
        StationId::new(0),
        ABA_ENERGY,
        ABA_ENERGY,
    );
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut().station_arrays_mut().add_items(
            StationId::new(0),
            StationSlotId(0),
            ABA_ITEMS,
        );
    }
    (universe, spatial, supplier_seg, demander_seg, power_source)
}

/// Observable per-peer state used for parity comparison:
/// `(new_buffer_charge, supplier_items, demander_items,
/// supplier_available_drones)`.
fn peer_snapshot(
    universe: &Universe,
    spatial: &SpatialSim,
    sup: SegmentId,
    dem: SegmentId,
    buffer: PowerBufferId,
) -> (u32, u16, u16, u16) {
    (
        buffer_charge(universe, sup, buffer),
        station_item_count(universe, sup, StationId::new(0)),
        station_item_count(universe, dem, StationId::new(0)),
        station_drone_state(spatial, sup, StationId::new(0)).0,
    )
}

/// C1 keystone: on a same-tick `[remove X, add@slotX]` slot reuse +
/// a flight whose owner is `src.local == X`, the server stamps station
/// generations + the power source and queues the drain POST-mutation
/// (in `enqueue_outputs`, after `execute_tick_impl` applies the batch —
/// its Pass-1 commit gate reads the NEW occupant's live `power_source`
/// link and stamps the flight's wire payload) and the client does
/// too (its ingest sits in post-mutation `tick_sim_inner`, not the
/// pre-mutation `handle_spatial_tick` wire handler; the wire flight
/// carries the committed stamp). Both must stamp NEW's generations and
/// queue the SAME `PowerBufferDrain`, so every later effect apply —
/// including the state-hashed buffer charge — is byte-identical across
/// peers. (#191 note: no charge moves at ingest on either peer; the
/// old `reserved_energy[NEW]` parity surface became drain-stamp parity,
/// observed through the identical dispatch-tick debit.)
///
/// Models the two peers as identically-built pairs and drives each through
/// the same order (apply the `[remove, add]` pair → ingest the
/// flight → tick). The server peer ingests via the batched `enqueue_outputs`
/// (NONE-stamped scheduler output — the commit gate stamps it); the client
/// peer via the per-flight wire-path `enqueue_flight_events` with the
/// committed stamp aboard. The two
/// ingress paths must produce identical stamps + queued effects (that
/// equivalence is the lockstep invariant); parity is asserted at ingest
/// (no charge moved), at dispatch (Withdraw + PowerBufferDrain + spatial
/// Dispatch), at delivery (Deposit), and at return (spatial Return) —
/// covering all five generation-stamped effects via their apply behavior.
#[test]
fn c1_post_mutation_ingest_stamps_new_on_both_paths() {
    let (mut su, mut ss, s_sup, s_dem, s_ps) = build_reused_supplier_peer();
    let (mut cu, mut cs, c_sup, c_dem, c_ps) = build_reused_supplier_peer();

    // Identical clocks (commits do not advance the tick).
    assert_eq!(su.current_tick(), cu.current_tick());
    // Identically-built peers allocate the same buffer row for NEW.
    assert_eq!(s_ps, c_ps, "deterministic NEW buffer claim on both peers");
    let dispatch_tick = su.current_tick() + 2;
    // Server ingests the scheduler-shaped NONE-stamped flight (Pass 1
    // stamps it in place); the client ingests the wire flight carrying
    // the committed stamp.
    let s_flight = synthetic_flight(s_sup, s_dem, dispatch_tick, 2, ABA_RESERVE, ABA_QTY, 1);
    let c_flight = synthetic_powered_flight(
        c_sup,
        c_dem,
        dispatch_tick,
        2,
        ABA_RESERVE,
        ABA_QTY,
        1,
        c_ps,
    );

    // POST-mutation ingest on both peers.
    let mut s_outputs = NetworkOutputs {
        flights: vec![s_flight],
        ..Default::default()
    };
    ss.enqueue_outputs(&su, &mut s_outputs);
    // The server commit gate stamped the NEW occupant's linked buffer
    // onto the wire payload — the stamp the client peer's flight carries.
    assert_eq!(
        (
            s_outputs.flights[0].power_source,
            s_outputs.flights[0].power_source_generation,
        ),
        s_ps,
        "server Pass-1 gate stamps the flight with NEW's live power_source link",
    );
    cs.enqueue_flight_events(&cu, &c_flight);

    // (1) Ingest moves NO charge on either peer (#191: the committed
    //     cost is a queued drain + server-private ledger, not a core
    //     reservation).
    let s0 = buffer_charge(&su, s_sup, s_ps.0);
    let c0 = buffer_charge(&cu, c_sup, c_ps.0);
    assert_eq!(
        s0, ABA_ENERGY,
        "server ingest queues the drain but moves no charge",
    );
    assert_eq!(c0, s0, "client ingest likewise — charge parity at ingest");

    // (2) At dispatch_tick: PowerBufferDrain (charge debit), PortWithdraw
    //     (supplier items), and spatial Dispatch (reservoir 8→7) all fire —
    //     iff their stamp == NEW's generations. Parity across peers.
    while su.current_tick() < dispatch_tick + 1 {
        ss.tick(&mut su);
    }
    while cu.current_tick() < dispatch_tick + 1 {
        cs.tick(&mut cu);
    }
    let s1 = peer_snapshot(&su, &ss, s_sup, s_dem, s_ps.0);
    let c1 = peer_snapshot(&cu, &cs, c_sup, c_dem, c_ps.0);
    assert_eq!(
        s1,
        (ABA_ENERGY - ABA_RESERVE, ABA_ITEMS - ABA_QTY, 0, 7,),
        "server: at dispatch NEW is charge-debited (400), item-withdrawn (7), \
         and dispatched (reservoir 8→7) — all stamps matched NEW",
    );
    assert_eq!(
        c1, s1,
        "client: dispatch-tick apply byte-identical to server",
    );

    // (3) At return_tick: PortDeposit (demander +qty) fired at delivery and
    //     spatial Return (reservoir 7→8) fired at return — parity across peers.
    let deadline = dispatch_tick + 2 + 2 + 1; // return_tick + 1
    while su.current_tick() < deadline {
        ss.tick(&mut su);
    }
    while cu.current_tick() < deadline {
        cs.tick(&mut cu);
    }
    let s2 = peer_snapshot(&su, &ss, s_sup, s_dem, s_ps.0);
    let c2 = peer_snapshot(&cu, &cs, c_sup, c_dem, c_ps.0);
    assert_eq!(
        s2,
        (ABA_ENERGY - ABA_RESERVE, ABA_ITEMS - ABA_QTY, ABA_QTY, 8,),
        "server: demander received 7 (Deposit) and the drone returned (reservoir 7→8)",
    );
    assert_eq!(
        c2, s2,
        "client: full round-trip apply byte-identical to server",
    );
}

/// C1 divergence demonstration — why ingest must be post-mutation.
/// Ingesting the flight BEFORE the same-tick `[remove X, add@slotX]`
/// mutation (a client that ran `apply_drone_outputs` in its wire
/// handler, before applying the paired tick's mutations) stamps the
/// flight's queued effects — the `PowerBufferDrain` included — with
/// OLD's station generation, so they ABA-skip at apply. The linked
/// buffer (which SURVIVES the slot reuse) is therefore never debited —
/// diverging from the server's post-mutation order, which stamps NEW's
/// generation and debits the buffer at dispatch (see the parity test
/// above). Charge is state-hashed, so this is exactly the lockstep
/// desync the post-mutation ingest ordering prevents. (#191 reshaped
/// the observable: the old `reserved_energy`-at-ingest divergence
/// became a drain-never-fires divergence.)
#[test]
fn c1_pre_mutation_ingest_diverges_stamping_old() {
    let (mut universe, mut spatial, sup, dem, old_ps) = setup_two_segment_pair(ABA_ENERGY, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed the OLD supplier so the flight actually commits (else the
    // outgoing reserve drops it and the divergence would be vacuous).
    seed_supply(&mut universe, sup, ABA_ITEMS);

    let dispatch_tick = universe.current_tick() + 5;
    // The wire flight carries the committed stamp of the buffer linked
    // to the OLD occupant.
    let flight =
        synthetic_powered_flight(sup, dem, dispatch_tick, 2, ABA_RESERVE, ABA_QTY, 1, old_ps);

    // PRE-mutation ingest (the divergent order under test): every queued
    // effect is stamped with OLD's station generation.
    spatial.enqueue_flight_events(&universe, &flight);

    // Same-tick slot reuse rotates the owner. The station generation
    // bumps; the linked buffer survives, still fully charged.
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        sup,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
    );
    assert_eq!(
        buffer_charge(&universe, sup, old_ps.0),
        ABA_ENERGY,
        "the linked buffer survives the slot reuse fully charged",
    );

    // Ticking through the flight: OLD-stamped effects ABA-skip the NEW
    // occupant, so the drain never fires and the buffer is never
    // debited — the server's post-mutation order would have debited
    // ABA_RESERVE at dispatch (parity test above).
    while universe.current_tick() < flight.return_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, sup, old_ps.0),
        ABA_ENERGY,
        "pre-mutation ingest: the buffer is never debited — the OLD-stamped \
         PowerBufferDrain ABA-skips on the owner gate, diverging from the \
         server's post-mutation dispatch-tick debit",
    );
}

// =============================================================================
// T7 — Item outgoing cancel-release ABA
// =============================================================================

/// T7: Cancel-release of an unfired `PortWithdraw` on a re-keyed SUPPLIER
/// station MUST NOT clear the NEW occupant's `reserved_outgoing` row —
/// the item-side cancel-release ABA (since #191 the item reservation is
/// the ONLY ingress-time reservation left; the energy side's cancel
/// story is T1's correlation-keyed drain sweep), exercising the
/// `station_aba_ok` gate on
/// the `slot_clear_outgoing_reservation` arm of `SpatialSim::cancel`.
///
/// Sequence (release-path mirror of T1's sweep):
///   - enqueue flight_A (qty=30) → reserves 30 on OLD supplier slot 0.
///   - remove + re-add the supplier at slot 0 (two paired commits) → OLD's
///     slot reset (reserved_outgoing zeroed); NEW gets a bumped generation.
///   - seed NEW with 50 items + a 20-item reservation (flight_B) so a
///     wrong-row release is observable in ANY build (an ungated
///     saturating-sub of 30 would drop NEW's 20 → 0).
///   - queue_cancel(flight_A, OwnerKilledOutbound) before flight_A dispatch.
///   - ASSERT: NEW supplier's reserved_outgoing == 20 (UNCHANGED) — the
///     OLD-stamped PortWithdraw's release ABA-skips NEW's bumped generation.
#[test]
fn t7_item_outgoing_cancel_release_skipped_on_aba() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    let cfg = factory_types::SlotLimitConfigId(0);
    let drone_net = DroneNetworkId(0);

    // Seed OLD supplier with items, then reserve 30 against flight_A.
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        100,
    );
    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let flight_a = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 2, 400, 30, 1);
    spatial.enqueue_flight_events(&universe, &flight_a);
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        30
    );

    // ABA: replace the supplier at slot 0 (NEW gets a bumped generation;
    // OLD's slot_states[0] reset to default → reserved_outgoing = 0).
    replace_station_at_slot(
        &mut universe,
        &mut spatial,
        supplier_seg,
        /*is_supplier=*/ true,
        drone_net,
        cfg,
    );
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        0,
        "NEW supplier starts with zero outgoing reservation",
    );

    // Seed NEW with items, then reserve 20 against flight_B so the
    // wrong-row release is observable in non-sanity builds. (No energy
    // seeding needed since #191 — the ingress takes no energy
    // reservation, and an unpowered synthetic flight enqueues no drain.)
    station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(supplier_seg, StationId::new(0)),
        StationSlotId(0),
        50,
    );
    let flight_b = synthetic_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick + 100,
        2,
        300,
        20,
        2,
    );
    spatial.enqueue_flight_events(&universe, &flight_b);
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        20,
        "NEW supplier has reserved_outgoing=20 after flight_B",
    );

    // Cancel flight_A BEFORE its dispatch_tick.
    let cancel_apply_tick = current + 1;
    spatial.queue_cancel(factory_drone::CancelOp {
        correlation: flight_a.request_id,
        network_id: flight_a.network_id,
        flight_id: flight_a.flight_id,
        demander_segment: demander_seg,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: cancel_apply_tick,
        flight: Some(factory_drone::CancelFlightRef {
            src_segment: supplier_seg,
            dst_segment: demander_seg,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    });
    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }

    // The OLD-stamped PortWithdraw was swept, but its release ABA-skips
    // NEW: reserved_outgoing stays 20 (an ungated wrong-row clear of 30
    // would saturating-sub NEW's 20 → 0, observable in any build mode).
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        20,
        "NEW supplier reserved_outgoing untouched after ABA-skipped cancel-release",
    );
}

// =============================================================================
// X1 / X2 — cross-item-withdrawal guard (a re-typed supply slot must not be
// drained by a flight decided against its OLD item type).
//
// The queued `PortWithdraw` is type-blind (`remove_items` drains whatever the
// slot holds; the effect's `item` is carried only for the rebroadcast), and a
// `SetItemType` does NOT bump the station generation, so the ABA gate does not
// catch a same-station re-type. Without the item-type guard, a flight decided
// for item A against a slot since re-typed to B would withdraw B stock and
// deliver it as A. Two windows, two halves of the guard:
//   X1 — re-typed BEFORE enqueue → rejected at `reserve_flight_outgoing`
//        (`ItemTypeMismatch`), no reservation, no withdraw. This is the
//        decide→enqueue window a stale `pending_outputs` flight rides.
//   X2 — re-typed AFTER enqueue, before pickup → the withdraw-apply half in
//        `Segment::apply_due_port_effects` releases the stale reservation and
//        skips the type-blind removal.
// =============================================================================

/// X1: a flight decided for ITEM_A is enqueued (server `enqueue_outputs`
/// path) AFTER the supply slot was re-typed ITEM_A→ITEM_B. The enqueue-half
/// guard must reject it: no outgoing reservation, and no cross-item withdraw
/// when ticked through dispatch.
#[test]
fn x1_enqueue_rejects_flight_after_supplier_retyped() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);

    // Seed the supplier (configured ITEM_A) with stock the type-blind
    // withdraw could wrongly drain.
    seed_supply(&mut universe, supplier_seg, 100);

    // Re-type the supply slot ITEM_A→ITEM_B (a user reconfig that lands
    // before the decided flight enqueues). Config changes; physical stock
    // stays.
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(ITEM_B));
    // Retypes are scheduled-only — use the scheduled paired commit.
    spatial
        .commit_segment_batch_paired_scheduled(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();
    let pre = station_item_count(&universe, supplier_seg, StationId::new(0));

    // A flight decided (pre-reconfig) for ITEM_A now enqueues against the
    // re-typed slot via the server/`pending_outputs` path.
    let dispatch_tick = universe.current_tick() + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 1, 200, 7, 1);
    assert_eq!(
        flight.item_type, ITEM_A,
        "fixture: the flight carries the OLD item"
    );
    spatial.enqueue_outputs(
        &universe,
        &mut NetworkOutputs {
            flights: vec![flight],
            ..Default::default()
        },
    );

    // Rejected at the outgoing reserve → no reservation taken (an ungated
    // enqueue would reserve 7 against the now-ITEM_B slot).
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        0,
        "flight rejected at enqueue — no cross-item reservation against the re-typed slot",
    );

    // No PortWithdraw was queued, so the stock is untouched through dispatch.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        pre,
        "supplier stock untouched — no type-blind cross-item withdrawal",
    );
}

/// X2 (withdraw-bounce backstop): a PUSH flight decided for ITEM_A
/// reserves while the supplier slot is still ITEM_A, then the slot is re-typed
/// ITEM_A→ITEM_B before the pickup applies. The withdraw-apply guard releases
/// the stale reservation, skips the type-blind removal, AND reports the bounce
/// so the addon sweeps the paired (still-pending, future-keyed) `PortDeposit`
/// at the demander — otherwise a type-blind deposit would fabricate 7 phantom
/// items there even though nothing was withdrawn.
///
/// Asserts both halves: the supplier stock is untouched + its reservation
/// released (the withdraw bounced), AND the demander never receives the swept
/// deposit (no phantom), so the total is conserved.
#[test]
fn x2_withdraw_bounce_sweeps_paired_deposit_after_supplier_retyped_mid_flight() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        setup_two_segment_pair(2000, 8);
    seed_supply(&mut universe, supplier_seg, 50);

    let supplier_pre = station_item_count(&universe, supplier_seg, StationId::new(0));
    let demander_pre = station_item_count(&universe, demander_seg, StationId::new(0));
    let total_pre = supplier_pre + demander_pre;

    // Enqueue while the slot is still ITEM_A — the enqueue-half guard passes
    // and reserves 7. PUSH: withdraw at `dispatch_tick`, deposit at
    // `dst_arrival_tick = dispatch_tick + 1` (so the deposit is strictly future
    // when the withdraw bounces — sweepable by the post_core react).
    let dispatch_tick = universe.current_tick() + 3;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 1, 200, 7, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        7,
        "flight reserved 7 against the still-ITEM_A slot",
    );

    // Re-type the slot ITEM_A→ITEM_B AFTER enqueue but BEFORE dispatch.
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(ITEM_B));
    // Retypes are scheduled-only — use the scheduled paired commit.
    spatial
        .commit_segment_batch_paired_scheduled(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();

    // Tick through dispatch: the PortWithdraw fires but the slot is now
    // ITEM_B != the flight's ITEM_A, so the removal is skipped, the stale
    // reservation released, and the bounce reported. The server's post_core
    // react sweeps the paired pending deposit on the demander the same tick.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, supplier_seg, StationId::new(0)),
        supplier_pre,
        "supplier stock untouched — type-blind cross-item withdrawal skipped \
         (an ungated apply would have drained 7)",
    );
    assert_eq!(
        station_reserved_outgoing(&universe, supplier_seg, StationId::new(0)),
        0,
        "stale outgoing reservation released — no capacity leak",
    );

    // Tick well past the would-be deposit (`dst_arrival_tick`) and return: the
    // paired deposit was swept, so the demander never receives the 7 phantom
    // items, and the total is conserved.
    while universe.current_tick() < dispatch_tick + 6 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_item_count(&universe, demander_seg, StationId::new(0)),
        demander_pre,
        "paired deposit swept — no phantom cargo fabricated at the demander \
         (an unswept type-blind deposit would have added 7)",
    );
    let total_post = station_item_count(&universe, supplier_seg, StationId::new(0))
        + station_item_count(&universe, demander_seg, StationId::new(0));
    assert_eq!(
        total_post, total_pre,
        "conservation: nothing withdrawn + nothing deposited ⇒ total unchanged",
    );
}
