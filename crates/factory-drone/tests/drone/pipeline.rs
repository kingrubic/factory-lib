//! The one-tick-deep scheduler pipeline.
//!
//! Covers, at the `SpatialSim` level: pipeline bootstrap depth + the
//! stamp invariant, mid-pipeline save/load resume, enqueue-time
//! rejection (the availability gate) composing an AgedOut-class
//! rejection cancel + immediate network-row retirement (the
//! reject-then-remove sequence), duplicate-cancel
//! idempotence, mirror demander release at the stamped tick (a
//! mini-lockstep loop feeding the server's wire outputs to a client
//! mirror), and PUSH/PULL pending-deadline parity across both
//! flight-commit ingress paths (server batched `enqueue_outputs` vs
//! client per-flight `enqueue_flight_events`).

use factory_core::logistics::SlotLimitConfig;
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::DroneCountChange;
use factory_drone::drone_coord::NetworkOutputs;
use factory_drone::policy::{DEMAND_REQUEST_SLACK, DEMAND_REQUEST_TIMEOUT};
use factory_drone::{FlightDirection, FlightDisposition, FlightInfo, PendingRequest, SpatialSim};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, SlotLimitConfigId, TransportMode,
};

const ITEM: factory_types::ItemType = 1;

/// Appends a demander-station segment (with its own pre-charged linked
/// power buffer) to an existing pipeline fixture.
fn add_demander_segment(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    world: factory_types::WorldId,
    cfg: SlotLimitConfigId,
    drone_net: DroneNetworkId,
    coords: GlobalPosition,
    drones: u16,
) -> SegmentId {
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(universe, world);
    let id = spatial.add_segment(universe, world, segment).unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::demand(ITEM, 50).with_min_batch_size(1)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_net,
            local_drones: DroneModeConfig::new(drones),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(universe, id, batch)
        .unwrap()
        .unwrap();
    // Linked pre-charged buffer: trip energy never throttles the cycle
    // (the role the old generously-powered charging network played).
    let _ = crate::common::add_linked_power_buffer(
        universe,
        spatial,
        id,
        SlotBankId::new(0),
        10_000,
        10_000,
    );
    id
}

/// One supplier-station segment + one demander-station segment (each
/// backed by a pre-charged linked power buffer, GH #191), wired to one
/// drone network — the minimal real
/// demand→decide→enqueue→dispatch cycle. `mirror` builds the
/// scheduler-off client variant of the SAME construction sequence
/// (identical ids / seeds ⇒ lockstep-comparable). `supplier_drones` /
/// `demander_drones` parameterize the two reservoirs (PUSH owner /
/// PULL owner).
fn build_pipeline_pair(
    mirror: bool,
    supplier_drones: u16,
    demander_drones: u16,
) -> (Universe, SpatialSim, SegmentId, SegmentId) {
    build_pipeline_pair_with_delay(
        mirror,
        supplier_drones,
        demander_drones,
        factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY,
    )
}

/// Like [`build_pipeline_pair`] but with an explicit construction-time
/// `drone_pipeline_delay` (restart-only config; replaces the removed
/// `set_drone_pipeline_delay`).
fn build_pipeline_pair_with_delay(
    mirror: bool,
    supplier_drones: u16,
    demander_drones: u16,
    pipeline_delay: factory_types::Ticks,
) -> (Universe, SpatialSim, SegmentId, SegmentId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = if mirror {
        SpatialSim::new_client_mirror_with_pipeline_delay(pipeline_delay)
    } else {
        SpatialSim::with_pipeline_delay(pipeline_delay)
    };
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let drone_net = spatial.add_drone_network();
    assert_eq!(drone_net, DroneNetworkId(0));

    let supplier_seg = {
        let segment = SegmentBuilder::new()
            .storage(1000, cfg)
            .build_for_world(&universe, world);
        let id = spatial.add_segment(&mut universe, world, segment).unwrap();
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM, 200, true)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(supplier_drones),
                global_drones: DroneModeConfig::default(),
            },
        });
        batch.slot_add_items(pending, SlotId(0), 200);
        spatial
            .commit_segment_batch_paired(&mut universe, id, batch)
            .unwrap()
            .unwrap();
        // Linked pre-charged buffer: trip energy never throttles the
        // cycle (the role the old charging network played).
        let _ = crate::common::add_linked_power_buffer(
            &mut universe,
            &mut spatial,
            id,
            SlotBankId::new(0),
            10_000,
            10_000,
        );
        id
    };

    let demander_seg = add_demander_segment(
        &mut universe,
        &mut spatial,
        world,
        cfg,
        drone_net,
        GlobalPosition::at_origin(10, 0),
        demander_drones,
    );

    (universe, spatial, supplier_seg, demander_seg)
}

/// Sum of the segment's pending-request `reserved_quantity` — the
/// ledger side of the slot-reservation conservation invariant
/// (`reserved_incoming == Σ pending reserved_quantity` for a
/// single-station single-slot fixture).
fn pending_reserved_total(spatial: &SpatialSim, segment: SegmentId) -> u16 {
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

/// The demander slot-0 `reserved_incoming` (same shape as the
/// belt_station_integration.rs / wave_apply.rs read helpers).
fn slot_reserved_incoming(universe: &Universe, segment_id: SegmentId, station_idx: u16) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(SlotBankId::new(station_idx))
        .and_then(|s| s.reserved_incoming(0))
        .unwrap_or(0)
}

/// The demander segment's pending-request correlations.
fn pending_correlations(spatial: &SpatialSim, segment: SegmentId) -> Vec<RequestId> {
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

/// The pending entry's deadline for `correlation`, if present.
fn pending_deadline(
    spatial: &SpatialSim,
    segment: SegmentId,
    correlation: RequestId,
) -> Option<u32> {
    spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .get(&correlation)
        .map(|pr| pr.deadline)
}

/// Ticks `spatial` until `tick()` returns a non-empty flight set.
/// Returns `(enqueue_tick, outputs)` for that tick — `enqueue_tick` is
/// also the number of `tick()` calls made BEFORE the returning one
/// (the sim starts at tick 0). Panics past `cap` ticks.
fn run_until_first_flight(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    cap: u32,
) -> (u32, NetworkOutputs) {
    for _ in 0..cap {
        let enqueue_tick = universe.current_tick();
        let outputs = spatial.tick(universe);
        if !outputs.flights.is_empty() {
            return (enqueue_tick, outputs);
        }
    }
    panic!("no flight scheduled within {cap} ticks");
}

// =========================================================================
// Bootstrap depth + the stamp invariant
// =========================================================================

/// Pipeline bootstrap + depth: the bootstrap tick enqueues only the
/// (empty) cleanup-merge, and the first flight enqueues exactly ONE
/// tick later than the pre-pipeline shape. Natural timing in this
/// fixture: the demander's first demand-gen pass finds an empty
/// segment-local supplier cache (the supplier's tick-0 capacity
/// broadcast distributes in the same post_core, after demand-gen) and
/// schedules a `CAPACITY_BROADCAST_INTERVAL + 1` retry wake → the
/// `DemandRequest` issues at tick 11's post_core → collected + decided
/// on the WORKER during tick 12 → enqueued at tick 13 (pre-pipeline:
/// decided and enqueued at tick 12). The stamp invariant holds at the
/// enqueue tick: `dispatch_tick == enqueue_tick + drone_pipeline_delay`
/// (the worker is told its `enqueue_tick` = spawn + 1 at hand-off).
#[test]
fn pipeline_bootstrap_first_flight_enqueues_one_tick_deep() {
    let (mut universe, mut spatial, _sup, _dem) = build_pipeline_pair(false, 4, 0);
    let delay = spatial.drone_pipeline_delay();

    let (enqueue_tick, outputs) = run_until_first_flight(&mut universe, &mut spatial, 30);
    let flight = outputs.flights[0];
    // Derived, not hardcoded: the first demand-gen
    // pass re-sleeps on a CAPACITY_BROADCAST_INTERVAL retry, so the
    // DemandRequest issues at post_core of tick `INTERVAL + 1`, is
    // collected at tick `INTERVAL + 2`'s pre_core, decided on the
    // worker during that tick, and enqueued one tick later — pipeline
    // depth = `INTERVAL + 3` (the pre-pipeline shape enqueued at
    // `INTERVAL + 2`). A broadcast-interval or retry change moves the
    // expectation with it instead of failing with a message blaming
    // pipeline depth.
    let expected_enqueue = factory_drone::CAPACITY_BROADCAST_INTERVAL + 3;
    assert_eq!(
        enqueue_tick, expected_enqueue,
        "pipeline depth: the demand collected at tick INTERVAL+2 decides on the worker \
         during that tick and enqueues at INTERVAL+3 (pre-pipeline: INTERVAL+2)"
    );
    assert_eq!(
        flight.dispatch_tick,
        enqueue_tick.wrapping_add(delay),
        "stamp invariant: dispatch_tick = enqueue_tick + drone_pipeline_delay \
         (the worker is told its enqueue_tick = spawn + 1 at hand-off)"
    );
}

// =========================================================================
// Mid-pipeline save/load
// =========================================================================

/// Saving BETWEEN the worker's decide tick and the enqueue tick (the
/// mid-pipeline boundary: `pending_outputs` is `Some`) round-trips the
/// pipeline state: the restored server's `state_hash` matches, the next
/// tick enqueues the identical flight set, and the two stay
/// hash-identical for several more ticks.
#[test]
fn save_load_mid_pipeline_resumes_identically() {
    // Probe run: find the first-flight enqueue tick T.
    let (mut p_universe, mut p_spatial, _ps, _pd) = build_pipeline_pair(false, 4, 0);
    let (first_flight_tick, _) = run_until_first_flight(&mut p_universe, &mut p_spatial, 30);

    // Fresh identical pair, stopped at the boundary BEFORE the enqueue
    // tick — the decided flight sits in `pending_outputs`
    // (mid-pipeline).
    let (mut universe, mut spatial, _sup, _dem) = build_pipeline_pair(false, 4, 0);
    for _ in 0..first_flight_tick {
        let outputs = spatial.tick(&mut universe);
        assert!(
            outputs.flights.is_empty(),
            "probe said the flight enqueues later"
        );
    }

    let bytes = spatial.to_save_bytes(&universe).expect("save");
    let (mut r_universe, mut r_spatial) = SpatialSim::from_save_bytes(&bytes).expect("load");
    assert_eq!(
        spatial.state_hash(&universe),
        r_spatial.state_hash(&r_universe),
        "restored state_hash matches at the mid-pipeline boundary"
    );

    // Both enqueue the SAME decided flight set on the next tick.
    let a = spatial.tick(&mut universe);
    let b = r_spatial.tick(&mut r_universe);
    let key = |o: &NetworkOutputs| -> Vec<(RequestId, u32, u16)> {
        o.flights
            .iter()
            .map(|f| (f.request_id, f.dispatch_tick, f.quantity))
            .collect()
    };
    assert!(
        !a.flights.is_empty(),
        "the saved pending decision enqueues on the post-save tick"
    );
    assert_eq!(
        key(&a),
        key(&b),
        "restored pipeline enqueues the identical flight set"
    );

    for tick in 0..8 {
        assert_eq!(
            spatial.state_hash(&universe),
            r_spatial.state_hash(&r_universe),
            "post-restore divergence at relative tick {tick}"
        );
        spatial.tick(&mut universe);
        r_spatial.tick(&mut r_universe);
    }
}

// =========================================================================
// Enqueue-time rejection: availability gate + rejection cancel +
// network-row retirement (reject-then-remove)
// =========================================================================

/// A drone-count reduction lands in the
/// decide→enqueue window (invisible to the C2 mutation floor — the
/// decided flight is server-only `pending_outputs` data). The enqueue
/// availability gate must reject the flight, ship NO flight on the
/// wire, compose one flagged AgedOut-class rejection cancel that
/// releases the demander at its stamped tick — and retire the
/// network-side rows immediately, so a LATER owner-station removal
/// walks no phantom row and emits no second cancel for the same
/// correlation (the reject-then-remove hazard).
#[test]
fn availability_rejection_composes_cancel_and_survives_owner_removal() {
    // Probe run: find the first-flight enqueue tick T.
    let (mut p_universe, mut p_spatial, _ps, _pd) = build_pipeline_pair(false, 4, 0);
    let (first_flight_tick, _) = run_until_first_flight(&mut p_universe, &mut p_spatial, 30);

    // Fresh identical pair, stopped at the decide→enqueue boundary.
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_pipeline_pair(false, 4, 0);
    let delay = spatial.drone_pipeline_delay();
    for _ in 0..first_flight_tick {
        spatial.tick(&mut universe);
    }
    let correlations = pending_correlations(&spatial, demander_seg);
    assert_eq!(
        correlations.len(),
        1,
        "one pending demand before the enqueue tick"
    );
    let correlation = correlations[0];

    // The decide→enqueue window: zero the supplier's reservoir. The C2
    // floor allows it (in_flight = 0, pending_dispatches = 0 — the
    // decided flight is not yet enqueued).
    spatial
        .apply_station_drone_count_change(
            &universe,
            supplier_seg,
            SlotBankId::new(0),
            TransportMode::Local,
            DroneCountChange::Set(0),
        )
        .expect("reduction is legal in the decide→enqueue window");

    // Enqueue tick: the availability gate rejects; the wire ships no
    // flight and exactly one flagged AgedOut rejection cancel.
    let enqueue_tick = universe.current_tick();
    let outputs = spatial.tick(&mut universe);
    assert!(
        outputs.flights.is_empty(),
        "rejected flight is filtered from the wire (accepted-set shipping)"
    );
    assert_eq!(outputs.demand_expirations.len(), 1, "one rejection cancel");
    let cancel = outputs.demand_expirations[0];
    assert_eq!(cancel.correlation, correlation);
    assert_eq!(cancel.disposition, FlightDisposition::AgedOut);
    assert_eq!(cancel.flight_id, FlightId::NONE);
    assert!(cancel.flight.is_none());
    assert!(
        cancel.target_never_enqueued,
        "rejection cancels are flagged"
    );
    assert_eq!(cancel.apply_at_tick, enqueue_tick.wrapping_add(delay));

    // The cancel applies at its stamped tick: the ORIGINAL correlation
    // leaves the demander's pending ledger (demand-gen may re-issue a
    // NEW request the same tick — that's the designed retry path).
    while universe.current_tick() <= cancel.apply_at_tick {
        spatial.tick(&mut universe);
    }
    assert!(
        !pending_correlations(&spatial, demander_seg).contains(&correlation),
        "rejection cancel released the demander's original pending entry"
    );

    // Reject-then-remove: the owner-station removal must find NO
    // phantom row (retired at the enqueue tick) — no second cancel for
    // the correlation, no Converted missing-Return assert.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(SlotBankId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();
    for _ in 0..(delay + 4) {
        let outputs = spatial.tick(&mut universe);
        assert!(
            outputs
                .demand_expirations
                .iter()
                .all(|c| c.correlation != correlation),
            "no second cancel for the retired rejected flight's correlation"
        );
    }
}

// =========================================================================
// Duplicate-cancel idempotence
// =========================================================================

/// Two identical AgedOut cancels for the same correlation at the same
/// apply tick: the first releases the demander's pending entry +
/// `reserved_incoming`; the second finds no entry and releases nothing
/// (no double-release, no underflow, no panic).
#[test]
fn duplicate_aged_out_cancel_is_idempotent() {
    // Supplier has ZERO drones ⇒ the demand can never schedule — the
    // pending entry sits untouched until our synthetic cancels land.
    // Seed supplier items so the demander's potential-supplier check
    // passes and demand-gen issues the request at all.
    let (mut universe, mut spatial, supplier_seg, demander_seg, _power_source) =
        crate::common::setup_two_segment_pair(2000, 0);
    crate::common::slot_add_items_via_queue(
        &mut universe,
        SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        SlotId(0),
        100,
    );

    // Let demand-gen issue the request + reservation (the first pass
    // schedules a CAPACITY_BROADCAST_INTERVAL retry — see the
    // bootstrap test's timing note).
    let mut correlations = Vec::new();
    for _ in 0..30 {
        spatial.tick(&mut universe);
        correlations = pending_correlations(&spatial, demander_seg);
        if !correlations.is_empty() {
            break;
        }
    }
    assert_eq!(correlations.len(), 1, "a pending demand within 30 ticks");
    let correlation = correlations[0];

    // The demand reservation is visible on the demander slot and
    // matches the ledger — the release observations below are
    // non-vacuous (the ledger-removal assert alone could not see a
    // reservation-release regression).
    let reserved_before = slot_reserved_incoming(&universe, demander_seg, 0);
    assert!(
        reserved_before > 0,
        "pending demand must hold a reserved_incoming reservation"
    );
    assert_eq!(
        reserved_before,
        pending_reserved_total(&spatial, demander_seg),
        "slot reservation must equal the pending ledger before the cancel"
    );

    let apply_at = universe.current_tick() + 2;
    let cancel = factory_drone::CancelOp {
        correlation,
        network_id: DroneNetworkId(0),
        flight_id: FlightId::NONE,
        demander_segment: demander_seg,
        disposition: FlightDisposition::AgedOut,
        apply_at_tick: apply_at,
        flight: None,
        target_never_enqueued: true,
    };
    spatial.queue_cancel(cancel);
    spatial.queue_cancel(cancel);

    while universe.current_tick() <= apply_at {
        spatial.tick(&mut universe);
    }
    assert!(
        !pending_correlations(&spatial, demander_seg).contains(&correlation),
        "first cancel released the pending entry"
    );
    // The release came off the slot exactly once. Demand-gen may
    // legitimately re-issue a FRESH request (new correlation, new
    // reservation) after the release, so the release observable is
    // CONSERVATION, not zero: slot `reserved_incoming` == Σ pending
    // `reserved_quantity`. A missing release leaves the slot above
    // the ledger; a double release (the duplicate is structurally
    // gated on the pending-entry removal — lookup returns None ⇒
    // short-circuit) or a saturating underflow leaves it below.
    assert_eq!(
        slot_reserved_incoming(&universe, demander_seg, 0),
        pending_reserved_total(&spatial, demander_seg),
        "slot reservation must equal the pending ledger after cancel + duplicate"
    );
    // A few more ticks: the duplicate already no-opped; nothing panics
    // and conservation holds through any re-issued demand.
    for _ in 0..3 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        slot_reserved_incoming(&universe, demander_seg, 0),
        pending_reserved_total(&spatial, demander_seg),
        "slot reservation stays ledger-conserved after the duplicate no-ops"
    );
}

// =========================================================================
// Mirror demander release at the stamped tick
// =========================================================================

/// Mini-lockstep loop: a client mirror (scheduler off) receives the
/// server's per-tick wire outputs (accepted flights + cancels) before
/// its own tick — production order. A rejection cancel rides the wire
/// and releases the MIRROR's identical dangling pending entry at the
/// same stamped tick as the server (mirror demand-gen runs
/// unconditionally, so its ledger matches by construction).
#[test]
fn mirror_demander_releases_on_wire_rejection_cancel() {
    let (mut su, mut ss, s_sup, s_dem) = build_pipeline_pair(false, 4, 0);
    let (mut cu, mut cs, c_sup, c_dem) = build_pipeline_pair(true, 4, 0);
    assert_eq!((s_sup, s_dem), (c_sup, c_dem), "identical construction");

    // Drives one lockstep tick: server first, then the mirror ingests
    // the server's wire outputs BEFORE its own tick (the production
    // `ReceiveSpatialTick` → `tick_sim` order).
    let lockstep_tick = |su: &mut Universe,
                         ss: &mut SpatialSim,
                         cu: &mut Universe,
                         cs: &mut SpatialSim|
     -> NetworkOutputs {
        let outputs = ss.tick(su);
        for flight in &outputs.flights {
            cs.enqueue_flight_events(cu, flight);
        }
        for cancel in &outputs.demand_expirations {
            cs.queue_cancel(*cancel);
        }
        cs.tick(cu);
        outputs
    };

    // Probe run: find the first-flight enqueue tick T on a twin server.
    let (mut p_universe, mut p_spatial, _ps, _pd) = build_pipeline_pair(false, 4, 0);
    let (first_flight_tick, _) = run_until_first_flight(&mut p_universe, &mut p_spatial, 30);

    // Lockstep up to the decide→enqueue boundary. Both peers hold the
    // identical pending entry.
    for _ in 0..first_flight_tick {
        lockstep_tick(&mut su, &mut ss, &mut cu, &mut cs);
    }
    let s_pending = pending_correlations(&ss, s_dem);
    let c_pending = pending_correlations(&cs, c_dem);
    assert_eq!(s_pending, c_pending, "mirror ledger matches the server's");
    assert_eq!(s_pending.len(), 1);
    let correlation = s_pending[0];

    // The decide→enqueue-window reduction lands on BOTH peers (as the
    // lockstep wire mutation would).
    for (u, s) in [(&mut su, &mut ss), (&mut cu, &mut cs)] {
        s.apply_station_drone_count_change(
            u,
            s_sup,
            SlotBankId::new(0),
            TransportMode::Local,
            DroneCountChange::Set(0),
        )
        .expect("lockstep drone-count reduction");
    }

    // Enqueue tick: the server rejects; the cancel rides the wire.
    let outputs = lockstep_tick(&mut su, &mut ss, &mut cu, &mut cs);
    assert!(outputs.flights.is_empty());
    assert_eq!(outputs.demand_expirations.len(), 1);
    let apply_at = outputs.demand_expirations[0].apply_at_tick;

    // Both peers release the entry at the stamped tick — in lockstep.
    while su.current_tick() <= apply_at {
        lockstep_tick(&mut su, &mut ss, &mut cu, &mut cs);
    }
    assert!(
        !pending_correlations(&ss, s_dem).contains(&correlation),
        "server released at the stamped tick"
    );
    assert!(
        !pending_correlations(&cs, c_dem).contains(&correlation),
        "mirror released the identical entry at the same stamped tick"
    );
}

// =========================================================================
// PUSH/PULL deadline parity across both flight-commit ingress paths
// =========================================================================

/// Seeds a base-deadline pending entry for `correlation` on
/// `segment`'s demander station (slot 0).
fn seed_pending(
    spatial: &SpatialSim,
    segment: SegmentId,
    correlation: RequestId,
    submitted: u32,
) -> u32 {
    let base_deadline = submitted.wrapping_add(DEMAND_REQUEST_TIMEOUT);
    spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests_mut()
        .insert(
            correlation,
            PendingRequest {
                station_id: SlotBankId::new(0),
                submitted_at: submitted,
                deadline: base_deadline,
                slot_id: SlotId(0),
                reserved_quantity: 1,
            },
        );
    base_deadline
}

/// Both flight-commit ingress paths (server batched
/// `enqueue_outputs`, client per-flight `enqueue_flight_events`) extend
/// the demander's pending deadline to the DeliveryCleanup tick +
/// `DEMAND_REQUEST_SLACK` — `dst_arrival_tick` for PUSH, `return_tick`
/// for PULL (the tick already attached to the cleanup event, no
/// re-derivation) — and the two paths produce the identical value.
#[test]
fn deadline_parity_push_uses_arrival_pull_uses_return() {
    // Two identical peers; demander gets drones (the PULL owner) so
    // the availability gate accepts the PULL flight on the batch path.
    let (su, mut ss, s_sup, s_dem) = build_pipeline_pair(false, 8, 2);
    let (cu, mut cs, c_sup, c_dem) = build_pipeline_pair(false, 8, 2);
    assert_eq!((s_sup, s_dem), (c_sup, c_dem));

    // --- PUSH: demander = dst; delivery tick = dst_arrival_tick. ---
    let push = FlightInfo {
        flight_id: FlightId(7),
        request_id: RequestId::from_segment(s_dem, 7),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(s_sup, SlotBankId::new(0)),
        dst: SlotBankRef::new(s_dem, SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 0,
        dispatch_tick: 5,
        dst_arrival_tick: 405,
        return_tick: 805,
        // Unpowered NONE stamp: zero-cost synthetic flight — the
        // deadline extension, not the energy drain, is under test.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    seed_pending(&ss, s_dem, push.request_id, 0);
    seed_pending(&cs, c_dem, push.request_id, 0);
    let _ = ss.enqueue_outputs(
        &su,
        &mut NetworkOutputs {
            flights: vec![push],
            ..Default::default()
        },
    );
    cs.enqueue_flight_events(&cu, &push);
    let s_push = pending_deadline(&ss, s_dem, push.request_id).unwrap();
    let c_push = pending_deadline(&cs, c_dem, push.request_id).unwrap();
    assert_eq!(
        s_push,
        push.dst_arrival_tick.wrapping_add(DEMAND_REQUEST_SLACK),
        "PUSH extends to dst_arrival_tick + slack"
    );
    assert_eq!(c_push, s_push, "PUSH deadline parity across ingress paths");

    // --- PULL: owner/demander = src; delivery tick = return_tick. ---
    let pull = FlightInfo {
        flight_id: FlightId(8),
        request_id: RequestId::from_segment(s_dem, 8),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(s_dem, SlotBankId::new(0)),
        dst: SlotBankRef::new(s_sup, SlotBankId::new(0)),
        direction: FlightDirection::Pull,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(10, 0),
        dst_pos: GlobalPosition::at_origin(0, 0),
        energy_cost: 0,
        dispatch_tick: 5,
        dst_arrival_tick: 405,
        return_tick: 805,
        // Unpowered NONE stamp: zero-cost synthetic flight — the
        // deadline extension, not the energy drain, is under test.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    seed_pending(&ss, s_dem, pull.request_id, 0);
    seed_pending(&cs, c_dem, pull.request_id, 0);
    let retired = ss.enqueue_outputs(
        &su,
        &mut NetworkOutputs {
            flights: vec![pull],
            ..Default::default()
        },
    );
    assert!(
        retired.is_empty(),
        "the PULL flight must be accepted, not rejected"
    );
    cs.enqueue_flight_events(&cu, &pull);
    let s_pull = pending_deadline(&ss, s_dem, pull.request_id).unwrap();
    let c_pull = pending_deadline(&cs, c_dem, pull.request_id).unwrap();
    assert_eq!(
        s_pull,
        pull.return_tick.wrapping_add(DEMAND_REQUEST_SLACK),
        "PULL extends to return_tick + slack (NOT dst_arrival_tick)"
    );
    assert_eq!(c_pull, s_pull, "PULL deadline parity across ingress paths");
}

// =========================================================================
// Pre-enqueue removal: the suppression pair — a removal
// landing in the decide→enqueue window flags its cleanup cancel and
// the enqueue pre-pass drops the paired pending-decided flight.
// =========================================================================

/// Already-freed OWNER-killed row: the owner station is removed while
/// its decided flight sits in `pending_outputs`. The cleanup kills the
/// flight row (freed), composes an `OwnerKilledOutbound` cancel, and
/// the funnel flags it `target_never_enqueued` (the correlation is in
/// `pending_outputs`). The enqueue tick suppresses the flight (no
/// malformed-flight loud-fail on the dead owner, no reservation,
/// nothing on the wire),
/// composes NO rejection cancel (one cancel per correlation — the
/// flagged cleanup cancel owns the demander release), and the
/// row-retirement is an idempotent no-op on the already-freed row.
#[test]
fn owner_removal_in_decide_window_suppresses_decided_flight() {
    let (mut p_universe, mut p_spatial, _ps, _pd) = build_pipeline_pair(false, 4, 0);
    let (first_flight_tick, _) = run_until_first_flight(&mut p_universe, &mut p_spatial, 30);

    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_pipeline_pair(false, 4, 0);
    for _ in 0..first_flight_tick {
        spatial.tick(&mut universe);
    }
    let correlations = pending_correlations(&spatial, demander_seg);
    assert_eq!(correlations.len(), 1);
    let correlation = correlations[0];

    // The decide→enqueue window: remove the OWNER (supplier) station.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(SlotBankId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .unwrap()
        .unwrap();

    // Enqueue tick: suppression — no flight ships, and the ONLY cancel
    // for the correlation is the flagged OwnerKilledOutbound cleanup
    // cancel (no rejection cancel piles on).
    let outputs = spatial.tick(&mut universe);
    assert!(outputs.flights.is_empty(), "suppressed flight never ships");
    let for_corr: Vec<_> = outputs
        .demand_expirations
        .iter()
        .filter(|c| c.correlation == correlation)
        .collect();
    assert_eq!(for_corr.len(), 1, "exactly one cancel per correlation");
    assert_eq!(
        for_corr[0].disposition,
        FlightDisposition::OwnerKilledOutbound
    );
    assert!(
        for_corr[0].target_never_enqueued,
        "funnel flagged the cancel"
    );
    let apply_at = for_corr[0].apply_at_tick;

    // The cancel releases the demander at its stamped tick; no second
    // cancel for the correlation ever appears (the freed row cannot be
    // walked again), and nothing panics.
    while universe.current_tick() <= apply_at {
        let o = spatial.tick(&mut universe);
        assert!(
            o.demand_expirations
                .iter()
                .all(|c| c.correlation != correlation),
            "no duplicate cancel"
        );
    }
    assert!(!pending_correlations(&spatial, demander_seg).contains(&correlation));
    for _ in 0..4 {
        let o = spatial.tick(&mut universe);
        assert!(
            o.demand_expirations
                .iter()
                .all(|c| c.correlation != correlation),
            "no late duplicate cancel"
        );
    }
}

/// Active CONVERTED row + the gated missing-Return assert + the
/// flagged-cancel save round-trip: the DEMANDER (non-owner
/// endpoint) is removed in the decide→enqueue window — the cleanup
/// CONVERTS the still-active row (drone "returns home") and flags the
/// `Converted` cancel. The enqueue tick suppresses the flight and
/// retires the ACTIVE row (validated `(flight_id, request_id)` match).
/// At `drone_pipeline_delay = 5` the flagged cancel sits QUEUED in
/// `pending_demand_expired_applies` for several ticks — a save in that
/// window must round-trip it (the flag included): when it applies, its
/// sweep finds nothing and the `Converted` missing-Return
/// `debug_assert` must be TOLERATED via `target_never_enqueued` on
/// both the original AND the restored sim (an unflagged cancel would
/// panic the sanity-check gate right here).
#[test]
fn demander_removal_converted_row_gated_assert_and_flagged_cancel_save_roundtrip() {
    let delay = 5;
    let (mut p_universe, mut p_spatial, _ps, _pd) =
        build_pipeline_pair_with_delay(false, 4, 0, delay);
    let (first_flight_tick, _) = run_until_first_flight(&mut p_universe, &mut p_spatial, 30);

    let (mut universe, mut spatial, _supplier_seg, demander_seg) =
        build_pipeline_pair_with_delay(false, 4, 0, delay);
    for _ in 0..first_flight_tick {
        spatial.tick(&mut universe);
    }
    let correlations = pending_correlations(&spatial, demander_seg);
    assert_eq!(correlations.len(), 1);
    let correlation = correlations[0];

    // The decide→enqueue window: remove the DEMANDER (non-owner) — the
    // cleanup converts the active row instead of freeing it.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(SlotBankId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg, batch)
        .unwrap()
        .unwrap();

    // Enqueue tick: suppression + the flagged Converted cancel.
    let outputs = spatial.tick(&mut universe);
    assert!(outputs.flights.is_empty(), "suppressed flight never ships");
    let for_corr: Vec<_> = outputs
        .demand_expirations
        .iter()
        .filter(|c| c.correlation == correlation)
        .collect();
    assert_eq!(for_corr.len(), 1, "exactly one cancel per correlation");
    assert!(matches!(
        for_corr[0].disposition,
        FlightDisposition::Converted { .. }
    ));
    assert!(
        for_corr[0].target_never_enqueued,
        "funnel flagged the cancel"
    );
    let apply_at = for_corr[0].apply_at_tick;
    assert!(
        apply_at > universe.current_tick(),
        "delay {delay} leaves the flagged cancel QUEUED across ticks"
    );

    // Mid-window save: the flagged cancel rides
    // `pending_demand_expired_applies` through the round trip.
    let bytes = spatial.to_save_bytes(&universe).expect("save");
    let (mut r_universe, mut r_spatial) = SpatialSim::from_save_bytes(&bytes).expect("load");
    assert_eq!(
        spatial.state_hash(&universe),
        r_spatial.state_hash(&r_universe)
    );

    // Run BOTH through the cancel's apply tick: the gated assert is
    // exercised on both sims (flag survived serialization) and they
    // stay hash-identical.
    while universe.current_tick() <= apply_at.wrapping_add(2) {
        spatial.tick(&mut universe);
        r_spatial.tick(&mut r_universe);
        assert_eq!(
            spatial.state_hash(&universe),
            r_spatial.state_hash(&r_universe),
            "post-restore divergence at tick {}",
            universe.current_tick()
        );
    }
}

// =========================================================================
// Rejection-cancel classes beyond availability
// =========================================================================

/// Outgoing-cargo reservation failure (the EXPECTED quiet belt-race
/// class — live `available_to_supply < quantity`): the batch path must
/// reject the flight, roll back its energy-ledger entry, compose the
/// flagged AgedOut rejection cancel, filter the flight from the wire,
/// and return it for row retirement. (The validity class shares this
/// exact composition path but is a debug-FATAL tripwire under the
/// sanity-check gate — its dev-loud `debug_assert!` fires before
/// composition. The #191 power-source commit gate also rejects
/// quietly; its coverage lives in `tests/power/energy_reservation.rs`.)
#[test]
fn outgoing_cargo_rejection_composes_flagged_cancel() {
    let (mut universe, mut spatial, supplier_seg, demander_seg) = build_pipeline_pair(false, 4, 0);
    let delay = spatial.drone_pipeline_delay();
    let enqueue_tick = universe.current_tick();

    // Supplier seeded 200 items; demand 250 ⇒ Insufficient (quiet).
    let flight = FlightInfo {
        flight_id: FlightId(3),
        request_id: RequestId::from_segment(demander_seg, 3),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        dst: SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM,
        quantity: 250,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 0,
        dispatch_tick: enqueue_tick + 5,
        dst_arrival_tick: enqueue_tick + 10,
        return_tick: enqueue_tick + 15,
        // Unpowered NONE stamp: the outgoing-cargo rejection class is
        // under test, not the energy drain.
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
        "the rejected flight is returned for network-row retirement"
    );
    assert!(
        outputs.flights.is_empty(),
        "rejected flight filtered from the wire"
    );
    assert_eq!(outputs.demand_expirations.len(), 1);
    let cancel = outputs.demand_expirations[0];
    assert_eq!(cancel.correlation, flight.request_id);
    assert_eq!(cancel.disposition, FlightDisposition::AgedOut);
    assert_eq!(cancel.flight_id, FlightId::NONE);
    assert!(cancel.target_never_enqueued);
    assert_eq!(cancel.apply_at_tick, enqueue_tick.wrapping_add(delay));

    // The queued cancel applies cleanly (no pending entry to release —
    // the AgedOut arm is a no-op on a missing ledger entry).
    while universe.current_tick() <= cancel.apply_at_tick {
        spatial.tick(&mut universe);
    }
}

/// Natural same-tick multi-`AgedOut`: two demands from
/// two demander segments, with ZERO drones anywhere, age out of the
/// network on the SAME tick (`NETWORK_DEMAND_EXPIRY_TICKS`) — the
/// batch must carry BOTH distinct cancels (unflagged: their requests
/// sat in `pending_demands`, never in `pending_outputs`), and both
/// demanders release at the stamped tick.
#[test]
fn natural_same_tick_multi_aged_out_distinct_cancels() {
    let (mut universe, mut spatial, _sup, dem_a) = build_pipeline_pair(false, 0, 0);
    let dem_b = add_demander_segment(
        &mut universe,
        &mut spatial,
        factory_types::WorldId(0),
        SlotLimitConfigId(0),
        DroneNetworkId(0),
        GlobalPosition::at_origin(20, 0),
        0,
    );

    let horizon = factory_drone::policy::NETWORK_DEMAND_EXPIRY_TICKS + 30;
    let mut expiry_batch: Option<(u32, Vec<factory_drone::CancelOp>)> = None;
    for _ in 0..horizon {
        let tick = universe.current_tick();
        let outputs = spatial.tick(&mut universe);
        if !outputs.demand_expirations.is_empty() {
            expiry_batch = Some((tick, outputs.demand_expirations.clone()));
            break;
        }
    }
    let (_tick, cancels) = expiry_batch.expect("demands must age out within the horizon");
    assert_eq!(cancels.len(), 2, "both demands expire in the SAME batch");
    assert_ne!(cancels[0].correlation, cancels[1].correlation);
    assert_eq!(cancels[0].apply_at_tick, cancels[1].apply_at_tick);
    let segs: std::collections::BTreeSet<_> = cancels.iter().map(|c| c.demander_segment).collect();
    assert_eq!(
        segs,
        [dem_a, dem_b].into_iter().collect(),
        "one cancel per demander segment"
    );
    for c in &cancels {
        assert_eq!(c.disposition, FlightDisposition::AgedOut);
        assert!(
            !c.target_never_enqueued,
            "natural expiries are unflagged (pending_demands, never pending_outputs)"
        );
    }

    let apply_at = cancels[0].apply_at_tick;
    while universe.current_tick() <= apply_at {
        spatial.tick(&mut universe);
    }
    // Pair each cancel with ITS OWN demander segment — no reliance on
    // the batch's ordering.
    for c in &cancels {
        assert!(
            !pending_correlations(&spatial, c.demander_segment).contains(&c.correlation),
            "demander {:?} released at the stamped tick",
            c.demander_segment
        );
    }
}

// =========================================================================
// Worker panic propagation
// =========================================================================

/// A scheduler-worker panic resurfaces on the driver thread at the
/// post_core barrier with the WORKER'S OWN payload (join +
/// resume_unwind in `propagate_scheduler_worker_panic`), not a generic
/// channel-disconnect message. Forced by poisoning a `DroneNetwork`
/// mutex before the first hand-off.
#[test]
fn worker_panic_resurfaces_on_driver_with_its_own_payload() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();

    // Poison the network mutex: a scoped thread locks it and panics.
    {
        let arc = std::sync::Arc::clone(
            spatial
                .drone_networks_iter()
                .next()
                .expect("network just added")
                .1,
        );
        let _ = std::thread::spawn(move || {
            let _guard = arc.lock().unwrap();
            panic!("test-poison the network mutex");
        })
        .join();
    }

    // First tick: the hand-off succeeds (networks non-empty), the
    // worker hits the poisoned lock and dies; the post_core barrier
    // joins the thread and re-raises its payload on this thread.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        spatial.tick(&mut universe);
    }));
    let payload = result.expect_err("the worker panic must propagate out of tick()");
    let msg = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_default();
    assert!(
        msg.contains("lock poisoned"),
        "the driver-side panic must carry the worker's own message, got: {msg}"
    );
}
