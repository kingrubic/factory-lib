//! Integration tests for the GH #191 trip-energy model: flights spend
//! from a segment-local power buffer linked as the owner station's
//! `power_source`. (The file name predates #191 — there is no core
//! energy-reservation column anymore; "reservation" now means the
//! server-private commit ledger.) The contract this file pins:
//!
//! * **Commit moves no charge.** Committed-but-undrained trip energy is
//!   server-private ledger state; the buffer's physical charge is
//!   untouched between flight commit and the dispatch tick, and the
//!   whole `energy_cost` leaves at the drain-apply (the wave head of
//!   `dispatch_tick`).
//! * **Overcommit is a commit-time rejection**, not an
//!   available-energy drop: the batch path's power-source gate
//!   (`charge − outstanding ≥ cost`) rejects the flight and composes
//!   the AgedOut-class rejection cancel.
//! * **Recall**: cancelling a flight whose drain is still queued sweeps
//!   the drain (charge never moves) and releases the server ledger
//!   entry, so a later commit can spend the full charge again.
//! * **No compensation**: a cancel arriving after the drain fired
//!   refunds nothing.
//! * **Best-effort at apply**: the drain clamps to the available
//!   charge (`drain_checked` → `min(amount, charge)`), and the
//!   double gate (owner-station generation + buffer generation)
//!   no-ops a stale stamp.

use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::DroneCountChange;
use factory_drone::SpatialSim;
use factory_drone::drone_coord::NetworkOutputs;
use factory_drone::{FlightDirection, FlightDisposition, FlightInfo};
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, SlotLimitConfigId, TransportMode,
};

use super::super::common::{self, buffer_charge};

const ITEM_A: ItemType = 1;

/// Delegates to the shared [`common::setup_two_segment_pair`] with the
/// supplier drone count this suite uses (8). Returns the supplier's
/// linked `(PowerBufferId, PowerBufferGeneration)` claim as the 5th
/// element — the buffer `supplier_energy` seeds (capacity == charge).
///
/// A flight requires the supplier to have available cargo to commit
/// (else it is dropped at the outgoing reserve — for the batch path
/// AFTER its energy ledger entry is rolled back). Seed the supply slot
/// with 100 items so these energy-focused flights commit; the
/// incidental outgoing reservation does not affect the charge
/// assertions.
fn setup_supplier_demander(
    supplier_energy: u32,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
    let (mut universe, spatial, supplier_seg, demander_seg, power_source) =
        common::setup_two_segment_pair(supplier_energy, 8);
    common::slot_add_items_via_queue(
        &mut universe,
        SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        SlotId(0),
        100,
    );
    (universe, spatial, supplier_seg, demander_seg, power_source)
}

/// A PUSH flight with a committed drain stamp: delegates to the shared
/// [`common::synthetic_powered_flight`] with this suite's fixed
/// `delivery_offset = 2` and `quantity = 1`. Its per-flight ingress
/// enqueues a `PowerBufferDrain` of `energy_cost` at `dispatch_tick`.
fn powered_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    energy_cost: u32,
    request_idx: u16,
    power_source: (PowerBufferId, PowerBufferGeneration),
) -> FlightInfo {
    common::synthetic_powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        energy_cost,
        1,
        request_idx,
        power_source,
    )
}

/// An UNSTAMPED PUSH flight for the batch path: `enqueue_outputs`'
/// power-source commit gate stamps it (or rejects it) at commit.
fn unstamped_flight(
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    dispatch_tick: u32,
    energy_cost: u32,
    request_idx: u16,
) -> FlightInfo {
    common::synthetic_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        2,
        energy_cost,
        1,
        request_idx,
    )
}

/// A PUSH `CancelOp` for `flight`, applying at `apply_at_tick`.
fn push_cancel(
    flight: &FlightInfo,
    disposition: FlightDisposition,
    apply_at_tick: u32,
) -> factory_drone::CancelOp {
    factory_drone::CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: flight.dst.segment,
        disposition,
        apply_at_tick,
        flight: Some(factory_drone::CancelFlightRef {
            src_segment: flight.src.segment,
            dst_segment: flight.dst.segment,
            src_station: SlotBankId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    }
}

/// Commit → dispatch happy path: the buffer's physical charge is
/// UNCHANGED from flight commit through the tick before dispatch, and
/// the full `energy_cost` leaves exactly at the dispatch-apply (the
/// wave head of `dispatch_tick`). The pre-#191 "available drops at
/// commit" observable is gone — committed-but-undrained energy is
/// server-private ledger state with no core column.
#[test]
fn charge_unchanged_until_dispatch_then_full_debit_at_apply() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    assert_eq!(buffer_charge(&universe, supplier_seg, power_source.0), 1000);

    let dispatch_tick = universe.current_tick() + 3;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        300,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // Post-commit: the drain is queued; zero charge moved.
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "commit moves no charge"
    );

    // Up to (but not including) the dispatch wave: still untouched.
    while universe.current_tick() < dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "charge intact through the tick before dispatch"
    );

    // The dispatch tick's wave applies the drain: full cost leaves.
    spatial.tick(&mut universe);
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        700,
        "the whole energy_cost debits at the dispatch-apply wave head"
    );
}

/// Multiple committed drains against the same buffer are independent
/// queue entries: nothing moves at commit, and the buffer loses the
/// SUM exactly when their shared dispatch tick applies.
#[test]
fn multiple_committed_drains_debit_sum_at_dispatch() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(2000);

    let dispatch_tick = universe.current_tick() + 5;
    let costs = [200, 350, 450];
    for (i, cost) in costs.iter().enumerate() {
        let flight = powered_flight(
            supplier_seg,
            demander_seg,
            dispatch_tick,
            *cost,
            i as u16 + 1,
            power_source,
        );
        spatial.enqueue_flight_events(&universe, &flight);
    }

    let total: u32 = costs.iter().sum();
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000,
        "three queued drains, zero charge moved at commit"
    );

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        2000 - total,
        "all three drains debited exactly their sum at the shared dispatch tick"
    );
}

/// Recall: cancelling BEFORE the dispatch tick sweeps the still-queued
/// drain — the charge never moves — and releases the flight's
/// server-only ledger entry, so a subsequent batch commit can spend
/// the FULL charge again. Both commits ride `enqueue_outputs` (the
/// path with the commit gate); if the cancel failed to release the
/// ledger, the second commit (100% of charge, with 80% still
/// outstanding) would be rejected — its acceptance is the release
/// observable the deleted `available_energy` column used to carry.
#[test]
fn cancel_before_dispatch_recalls_queued_drain_and_frees_commit_budget() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let flight = unstamped_flight(supplier_seg, demander_seg, dispatch_tick, 800, 1);
    let mut outputs = NetworkOutputs {
        flights: vec![flight],
        ..Default::default()
    };
    let retired = spatial.enqueue_outputs(&universe, &mut outputs);
    assert!(retired.is_empty(), "commit accepted (800 ≤ 1000)");
    assert_eq!(
        outputs.flights[0].power_source, power_source.0,
        "the commit gate stamped the wire payload with the linked buffer"
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "commit moves no charge"
    );
    let committed = outputs.flights[0];

    // Cancel with an apply tick BEFORE dispatch: the sweep recalls the
    // queued drain and drops the ledger entry.
    let cancel_apply_tick = current + 1;
    spatial.queue_cancel(push_cancel(
        &committed,
        FlightDisposition::OwnerKilledOutbound,
        cancel_apply_tick,
    ));
    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() <= dispatch_tick,
        "cancel must fire before dispatch"
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "recalled drain never fired — charge untouched"
    );

    // The freed budget: a full-charge commit is accepted again. (The
    // old flight's dispatch tick is still in the future, so this can
    // only pass if the cancel released its 800 J ledger entry — the
    // tick-expiry sweep has not retired it yet.)
    let flight2 = unstamped_flight(supplier_seg, demander_seg, dispatch_tick + 5, 1000, 2);
    let mut outputs2 = NetworkOutputs {
        flights: vec![flight2],
        ..Default::default()
    };
    let retired2 = spatial.enqueue_outputs(&universe, &mut outputs2);
    assert!(
        retired2.is_empty(),
        "post-recall commit can spend the full charge again"
    );

    // And the recalled flight's old dispatch tick passes without any
    // debit; the second flight's drain then takes the whole 1000.
    while universe.current_tick() < dispatch_tick + 5 + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        0,
        "only the second flight's drain fired (1000 − 1000)"
    );
}

/// A cancel arriving AFTER the drain fired compensates nothing: the
/// charge stays debited (the sweep finds no queued drain, and there is
/// no reservation column left to release).
#[test]
fn cancel_after_drain_fired_no_compensation() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let dispatch_tick = universe.current_tick() + 2;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        300,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, supplier_seg, power_source.0), 700);

    // Cancel after the fact — nothing to sweep, nothing refunded.
    let cancel_apply_tick = universe.current_tick() + 1;
    spatial.queue_cancel(push_cancel(
        &flight,
        FlightDisposition::OwnerKilledOutbound,
        cancel_apply_tick,
    ));
    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        700,
        "no compensation for a drain that already fired"
    );
}

/// Best-effort apply: a drain whose amount exceeds the live charge
/// debits only what is there (`drain_checked` clamps to the available
/// charge) — no underflow, no panic. Reachable in production because
/// the charge can legitimately drop between commit and apply (the
/// `Immediate`-lane `DrainPowerBuffer` op, another network sharing the
/// buffer); here the client-trusting per-flight ingress carries an
/// over-charge stamp directly.
#[test]
fn drain_clamps_to_available_charge() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let dispatch_tick = universe.current_tick() + 2;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        5000, // > the buffer's 1000 charge
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        0,
        "over-charge drain clamps: debits the available 1000, no underflow"
    );
}

/// Overcommit surfaces as flight REJECTION at commit, not as an
/// available-energy drop: with 700 of the 1000 J already committed
/// (ledger-outstanding, charge still physically 1000), a second
/// 700 J flight fails the gate `charge − outstanding ≥ cost`, ships
/// nothing, and composes the flagged AgedOut-class rejection cancel
/// for its demander. Only the first flight's drain ever fires.
#[test]
fn overcommit_rejected_at_commit_not_at_charge() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let dispatch_tick = universe.current_tick() + 5;
    let flight_a = unstamped_flight(supplier_seg, demander_seg, dispatch_tick, 700, 1);
    let mut outputs_a = NetworkOutputs {
        flights: vec![flight_a],
        ..Default::default()
    };
    let retired_a = spatial.enqueue_outputs(&universe, &mut outputs_a);
    assert!(retired_a.is_empty(), "first 700 J commit accepted");

    // Physical charge is still untouched — exactly why the second
    // commit must be gated on the LEDGER, not the charge.
    assert_eq!(buffer_charge(&universe, supplier_seg, power_source.0), 1000);

    let flight_b = unstamped_flight(supplier_seg, demander_seg, dispatch_tick, 700, 2);
    let mut outputs_b = NetworkOutputs {
        flights: vec![flight_b],
        ..Default::default()
    };
    let retired_b = spatial.enqueue_outputs(&universe, &mut outputs_b);
    assert_eq!(
        retired_b,
        vec![(flight_b.network_id, flight_b.flight_id, flight_b.request_id)],
        "second 700 J commit rejected (1000 − 700 outstanding < 700)"
    );
    assert!(
        outputs_b.flights.is_empty(),
        "rejected flight filtered from the wire"
    );
    assert_eq!(outputs_b.demand_expirations.len(), 1);
    let cancel = outputs_b.demand_expirations[0];
    assert_eq!(cancel.correlation, flight_b.request_id);
    assert_eq!(cancel.disposition, FlightDisposition::AgedOut);
    assert!(
        cancel.target_never_enqueued,
        "rejection cancels are flagged"
    );

    // Only flight_a's drain fires.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        300,
        "exactly the accepted flight's 700 J left"
    );
}

/// PULL energy targets `flight.src` (the owner/dispatcher = the
/// demander), and an owner with NO `power_source` link advertises no
/// trip energy: the commit gate rejects the powered PULL quietly
/// (link `None` → reject; the old fixture's never-charging
/// `power_network_id: None` parity), and the far supplier's buffer is
/// never touched. Replaces the pre-#191 `apply_port_energy_reserve`
/// abort-at-enqueue coverage.
#[test]
fn pull_flight_against_unlinked_owner_rejected_at_commit() {
    let (universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    // The demander must pass the drone-availability pre-pass so the
    // POWER gate is what rejects (the fixture demander owns 0 drones).
    spatial
        .apply_station_drone_count_change(
            &universe,
            demander_seg,
            SlotBankId::new(0),
            TransportMode::Local,
            DroneCountChange::Add(4),
        )
        .expect("give the PULL owner drones");

    let dispatch_tick = universe.current_tick() + 2;
    // PULL: src = owner = demander (unlinked); dst = supplier.
    let flight = FlightInfo {
        flight_id: FlightId(42),
        request_id: RequestId::from_segment(demander_seg, 42),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        dst: SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(100, 0),
        dst_pos: GlobalPosition::at_origin(0, 0),
        energy_cost: 250,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + 2,
        return_tick: dispatch_tick + 4,
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    let mut outputs = NetworkOutputs {
        flights: vec![flight],
        ..Default::default()
    };
    let retired = spatial.enqueue_outputs(&universe, &mut outputs);

    assert_eq!(
        retired,
        vec![(flight.network_id, flight.flight_id, flight.request_id)],
        "powered PULL with an unlinked owner is rejected at commit"
    );
    assert!(outputs.flights.is_empty(), "nothing ships");
    assert_eq!(
        outputs.demand_expirations.len(),
        1,
        "the rejection composes its AgedOut cancel"
    );
    // The SUPPLIER's buffer (the only linked buffer in the fixture) is
    // untouched — the energy debit was aimed at the owner, and the
    // rejection enqueued nothing anywhere.
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "rejected PULL flight must not touch the supplier's charge"
    );
}

/// Converted disposition: the cancel sweep mask intentionally OMITS
/// `EnergyWithdraw`-tagged drains, so the queued `PowerBufferDrain`
/// stays live and the energy IS consumed at `dispatch_tick` despite
/// the cancel — a Converted flight still physically flies the
/// re-routed return trip. Pins the `cancel_sweep_kinds` contract: a
/// future "fix" adding the drain to the Converted mask would silently
/// refund flown trips and corrupt energy conservation.
#[test]
fn converted_disposition_retains_queued_drain() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        400,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // Converted cancel BEFORE dispatch.
    let cancel_apply_tick = current + 1;
    let new_return_tick = dispatch_tick + 10;
    spatial.queue_cancel(push_cancel(
        &flight,
        FlightDisposition::Converted { new_return_tick },
        cancel_apply_tick,
    ));

    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "nothing moves at the Converted cancel (the drain is still queued)"
    );

    // Past dispatch: the retained drain fires.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        600,
        "Converted flight still consumes its trip energy at dispatch_tick"
    );
}

/// The drain's double gate, both arms in one scenario each (the
/// isolated per-arm pins live in
/// `tests/drone/station_slot_aba.rs::{t2_drain_skipped_on_owner_aba,
/// t2b_drain_skipped_on_buffer_aba}`):
///
/// * **stale buffer generation** — the stamped buffer row is removed
///   and re-added (two-commit split so the freelist reuses the slot
///   with a bumped generation, the #119 lesson) → the drain no-ops
///   against the new occupant;
/// * **replaced owner station** — the owner station's slot is reused
///   (generation bump) while the buffer stays live; the synthetic
///   flight has no network row, so no cleanup cancel ever sweeps the
///   drain (the future-stamped-cancel-loses-the-race shape) and the
///   owner-generation gate is all that stops the debit.
#[test]
fn double_gate_aba_stale_buffer_or_replaced_owner_no_op() {
    // ---- Arm 1: stale BUFFER generation. ----
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let dispatch_tick = universe.current_tick() + 4;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        400,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // Two-commit remove → re-add: the freelist reuses the row with a
    // bumped generation (a single batch runs adds before removes and
    // would tail-append instead).
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_power_buffer(power_source.0);
        spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
    }
    let reused = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_power_buffer(1000, 0);
        let cr = spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
        cr.added_power_buffers[0].expect("power-buffer adds are infallible")
    };
    assert_eq!(reused.0, power_source.0, "fixture teeth: slot reused");
    assert_ne!(reused.1, power_source.1, "fixture teeth: generation bumped");
    {
        let seg_arc = universe.segment(supplier_seg).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.power_buffer_arrays_mut().add_charge(reused.0, 900);
    }

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, reused.0),
        900,
        "stale-buffer-generation drain no-ops on the reused row"
    );

    // ---- Arm 2: replaced OWNER station (buffer stays live). ----
    let (mut universe, mut spatial, supplier_seg, demander_seg, power_source) =
        setup_supplier_demander(1000);

    let dispatch_tick = universe.current_tick() + 4;
    let flight = powered_flight(
        supplier_seg,
        demander_seg,
        dispatch_tick,
        400,
        1,
        power_source,
    );
    spatial.enqueue_flight_events(&universe, &flight);

    // Two-commit station replace at slot 0: generation bumps; the
    // linked buffer (a segment entity) keeps its charge and its OWN
    // live generation, so only the owner gate can stop the drain.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank(SlotBankId::new(0));
        spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
    }
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: factory_core::port::SlotBankConfig::new(
                vec![factory_core::port::SlotConfig::supply(ITEM_A, 100, false)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(8),
                global_drones: DroneModeConfig::default(),
            },
        });
        spatial
            .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
            .unwrap()
            .unwrap();
    }

    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, power_source.0),
        1000,
        "replaced-owner drain no-ops: the live buffer keeps its full charge"
    );
}
