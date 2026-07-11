//! `SpatialSim`-level integration tests for `SpatialSegmentOp::SetStationNetwork`
//! (GH #237) — re-homing a placed station across drone networks.
//!
//! Driven against a REAL scheduled drone flight + the real paired
//! segment-mutation pipeline (not synthetic wire injection), these cover:
//!
//! * **Lockstep parity** — the shared `apply_wire_spatial_segment_batch`
//!   body run on a server + a client mirror over byte-identical state
//!   yields byte-identical per-world hashes (the server-only cancel sweep +
//!   scheduler-cache drop touch no hashed state), and the departure-network
//!   eviction / arrival-network re-advertisement are observable.
//! * **Straddling flight untouched** — a flight scheduled on network A
//!   completes and conserves its cargo across a mid-flight re-home to B.
//! * **Removal-after-re-home** (the round-2 hardening pin, both disposition
//!   arms) — after a re-home the removal walks the station's *current*
//!   network; the complement sweep must catch the straddling old-network
//!   flight, else cargo fabricates (kill arm) or is lost (convert arm).
//! * **The three demand-expiry classes** — network-side pending demand /
//!   queued in-window demand / this tick's decided-but-unenqueued flight —
//!   each releasing the demander reservation, each non-vacuous under its
//!   sweep-arm neuter.
//! * **Restore carry** — the re-homed membership survives save/restore.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_drone::mutation::{SpatialSegmentOp, StationWireRef, apply_wire_spatial_segment_batch};
use factory_drone::{FlightDirection, FlightInfo, SpatialSim};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, Power, RequestId, SegmentId, SlotBankId, SlotBankRef, SlotLimitConfigId, Ticks,
    WorldId,
};

use super::super::common::{
    ITEM_A, add_power_network_in, build_drone_demander_segment_with_drones,
    build_drone_push_supplier_segment,
};

const POWER_GEN: Power = 50_000;

// =============================================================================
// Fixtures
// =============================================================================

/// A single-world PUSH network A (supplier at origin, demander 50 units away),
/// plus a second live network B to re-home into. `SpatialSim` constructed via
/// `make` so the same builder sequence produces a server or a client mirror.
struct Scenario {
    universe: Universe,
    spatial: SpatialSim,
    world: WorldId,
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    network_a: DroneNetworkId,
    network_b: DroneNetworkId,
}

fn build_scenario(make: impl FnOnce() -> SpatialSim, delay: Ticks, items: u16) -> Scenario {
    let mut universe = Universe::new_sequential();
    let mut spatial = make();
    let _ = delay; // pipeline delay is baked by `make`
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (node, net) = add_power_network_in(&mut universe, world, POWER_GEN);
    let network_a = spatial.add_drone_network();
    let network_b = spatial.add_drone_network();

    let supplier_seg = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        node,
        net,
        network_a,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        items,
        cfg,
    );
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        net,
        network_a,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        0, // zero drones ⇒ deterministic PUSH (the supplier dispatches)
        cfg,
    );
    Scenario {
        universe,
        spatial,
        world,
        supplier_seg,
        demander_seg,
        network_a,
        network_b,
    }
}

fn station0(seg: SegmentId) -> SlotBankRef {
    SlotBankRef::new(seg, SlotBankId::new(0))
}

/// The station's current drone-network membership (the spatial `station_index`).
fn station_network(spatial: &SpatialSim, seg: SegmentId) -> DroneNetworkId {
    spatial
        .with_segment_spatial(seg, |s| s.station_index().network_id(SlotBankId::new(0)))
        .unwrap()
}

/// The demander segment's live slot-0 item count (0 if absent/tombstoned).
fn demander_item_count(universe: &Universe, seg: SegmentId) -> u16 {
    universe
        .segment(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_state_item_count(0, 0)
        .unwrap_or(0)
}

/// Supplier station slot-0 count (the src supply slot; 0 if tombstoned).
fn supplier_slot_count(universe: &Universe, seg: SegmentId) -> u16 {
    universe
        .segment(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(SlotBankId::new(0))
        .map(|s| s.item_count_unchecked(0))
        .unwrap_or(0)
}

fn pending_correlations(spatial: &SpatialSim, seg: SegmentId) -> Vec<RequestId> {
    spatial
        .segment_spatial(seg)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .keys()
        .copied()
        .collect()
}

/// Re-home station-0 of `seg` to `network` through the shared wire apply body
/// (the same function both peers run). Panics on any per-op failure.
fn rehome(universe: &Universe, spatial: &mut SpatialSim, seg: SegmentId, network: DroneNetworkId) {
    let generation = universe
        .segment_arc(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(SlotBankId::new(0).idx())
        .unwrap()
        .raw();
    let outcome = apply_wire_spatial_segment_batch(
        universe,
        spatial,
        seg,
        vec![SpatialSegmentOp::SetStationNetwork {
            station: StationWireRef {
                id: SlotBankId::new(0),
                generation,
            },
            network_id: network,
            network_generation: 0,
        }],
    )
    .expect("apply succeeds");
    assert!(
        outcome.operation_failures.is_empty(),
        "re-home op failed: {:?}",
        outcome.operation_failures
    );
}

fn remove_station0(universe: &mut Universe, spatial: &mut SpatialSim, seg: SegmentId) {
    let mut batch = SegmentMutationBatch::new();
    batch.remove_slot_bank(SlotBankId::new(0));
    spatial
        .commit_segment_batch_paired(universe, seg, batch)
        .expect("segment present")
        .expect("station removal commits");
}

/// Tick until a flight is broadcast; return it.
fn dispatch_one_flight(universe: &mut Universe, spatial: &mut SpatialSim, cap: u32) -> FlightInfo {
    for _ in 0..cap {
        let outputs = spatial.tick(universe);
        if let Some(f) = outputs.flights.first() {
            return *f;
        }
    }
    panic!("no flight dispatched within {cap} ticks");
}

/// Tick until `tick()` first returns a non-empty flight set; returns that
/// tick index (= the number of `tick()` calls before it).
fn run_until_first_flight_tick(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    cap: Ticks,
) -> Ticks {
    for _ in 0..cap {
        let enqueue_tick = universe.current_tick();
        if !spatial.tick(universe).flights.is_empty() {
            return enqueue_tick;
        }
    }
    panic!("no flight enqueued within {cap} ticks");
}

// =============================================================================
// Test 1 — lockstep parity (shared apply is hash-identical on both peers)
// =============================================================================

/// The shared `apply_wire_spatial_segment_batch` re-home body run on a server
/// and a client mirror over byte-identical pre-apply state yields
/// byte-identical per-world hashes: the both-peer steps (queued-demand scrub,
/// replicated supplier-surface scrub, coord-registry transfer, membership +
/// wake) mutate hashed `segment_spatial`; the server-only steps (wire-cancel
/// sweep, scheduler `supplier_cache` drop, eviction carrier) touch only
/// unhashed state, so the peers cannot diverge. Also asserts the observable
/// side effects the wire relies on: the departure eviction is recorded, and
/// the station re-advertises into the arrival network within a broadcast
/// interval.
#[test]
fn rehome_lockstep_hash_parity_and_readvertise() {
    // Build byte-identical scenarios on a server + a client mirror. Tick both
    // to the same steady state via the SAME server-authoritative tick — the
    // mirror would normally consume wire outputs, but for a hash-parity probe
    // we drive both with the identical builder + no scheduler divergence by
    // comparing hashes immediately after the shared apply on freshly-built,
    // un-ticked state.
    let mut server = build_scenario(SpatialSim::new, 0, 50);
    let mut mirror = build_scenario(SpatialSim::new_client_mirror, 0, 50);

    // Pre-apply parity: identical construction ⇒ identical world hash.
    assert_eq!(
        server
            .spatial
            .world_state_hash(&server.universe, server.world),
        mirror
            .spatial
            .world_state_hash(&mirror.universe, mirror.world),
        "pre-apply: identical construction must hash identically",
    );

    // Apply the SAME re-home (supplier A→B) through the shared body on both.
    rehome(
        &server.universe,
        &mut server.spatial,
        server.supplier_seg,
        server.network_b,
    );
    rehome(
        &mirror.universe,
        &mut mirror.spatial,
        mirror.supplier_seg,
        mirror.network_b,
    );

    // Post-apply parity: the shared body is hash-identical across server +
    // mirror despite the server-only cancel sweep + cache drop.
    assert_eq!(
        server
            .spatial
            .world_state_hash(&server.universe, server.world),
        mirror
            .spatial
            .world_state_hash(&mirror.universe, mirror.world),
        "post-apply: server + mirror must hash identically (server-only steps are unhashed)",
    );
    assert_eq!(
        station_network(&server.spatial, server.supplier_seg),
        server.network_b,
        "supplier re-homed to B",
    );
    assert_eq!(
        station_network(&mirror.spatial, mirror.supplier_seg),
        mirror.network_b,
        "mirror re-homed to B in lockstep",
    );

    // Server-only observable: the departure-network eviction is recorded for
    // the `evicted_suppliers` wire carrier so unheld-world mirrors converge.
    assert_eq!(
        server.spatial.take_supplier_evictions(),
        vec![station0(server.supplier_seg)],
        "the departure-network supplier eviction is recorded",
    );

    // Re-advertisement: within a capacity-broadcast interval the re-homed
    // supplier appears in network B's per-segment sub-cache (and not A's).
    let mut in_b = false;
    for _ in 0..(factory_drone::CAPACITY_BROADCAST_INTERVAL + 4) {
        server.spatial.tick(&mut server.universe);
        let has_b = server
            .spatial
            .segment_spatial(server.supplier_seg)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            .supplier_cache(server.network_b)
            .map(|c| !c.is_empty())
            .unwrap_or(false);
        if has_b {
            in_b = true;
            break;
        }
    }
    assert!(
        in_b,
        "the re-homed supplier re-advertised into network B's sub-cache",
    );
}

// =============================================================================
// Test 2 — a straddling flight completes untouched across a re-home
// =============================================================================

/// A flight scheduled on network A is mid-Outbound when the supplier re-homes
/// to B. The re-home does not touch in-flight flights (they bake `network_id`
/// at schedule time), so the flight delivers normally and cargo is conserved.
#[test]
fn straddling_flight_completes_untouched_across_rehome() {
    let mut s = build_scenario(SpatialSim::new, 0, 50);
    let flight = dispatch_one_flight(&mut s.universe, &mut s.spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Push);
    // Advance past pickup so cargo is aboard, before delivery.
    while s.universe.current_tick() <= flight.dispatch_tick {
        s.spatial.tick(&mut s.universe);
    }
    assert!(s.universe.current_tick() < flight.dst_arrival_tick);
    let before = demander_item_count(&s.universe, s.demander_seg);

    // Re-home the supplier (the flight owner) mid-flight.
    rehome(&s.universe, &mut s.spatial, s.supplier_seg, s.network_b);
    assert_eq!(station_network(&s.spatial, s.supplier_seg), s.network_b);
    assert!(
        s.spatial.flight(flight.request_id).is_some(),
        "the in-flight row survives the re-home",
    );

    // Deliver.
    while s.universe.current_tick() <= flight.return_tick + 4 {
        s.spatial.tick(&mut s.universe);
    }
    assert_eq!(
        demander_item_count(&s.universe, s.demander_seg),
        before + flight.quantity,
        "the straddling flight delivered its cargo untouched (conserved)",
    );
}

// =============================================================================
// Test 2b — removal after re-home (the round-2 hardening), both arms
// =============================================================================

/// **Kill arm.** Re-home the SUPPLIER (flight owner) A→B while its PUSH flight
/// is pre-pickup, then remove the supplier. The removal walks B (the current
/// network) and finds nothing; the complement sweep must catch the straddling
/// A-flight and sweep its paired deposit — else the deposit fires at the
/// demander with no debit at the tombstoned supplier: **cargo fabrication**.
///
/// Neuter: with the `AllExcept` complement sweep removed from
/// `cleanup_drone_network_for_removed_station`, the demander gains
/// `flight.quantity` (fabrication) and this assertion fails.
#[test]
fn removal_after_rehome_pre_pickup_push_fabricates_no_cargo() {
    // Wide decide→pickup window so re-home + removal both land pre-pickup.
    let mut s = build_scenario(|| SpatialSim::with_pipeline_delay(20), 20, 50);
    run_until_first_flight_tick(&mut s.universe, &mut s.spatial, 80);
    let flight = s
        .spatial
        .active_flights()
        .next()
        .expect("the emitted flight has a registry row")
        .flight;
    assert!(
        factory_types::tick_is_after(flight.dispatch_tick, s.universe.current_tick()),
        "arrangement: pre-pickup (withdraw not yet fired)",
    );
    let before = demander_item_count(&s.universe, s.demander_seg);

    // Re-home the supplier A→B, then remove it — both inside the window.
    rehome(&s.universe, &mut s.spatial, s.supplier_seg, s.network_b);
    assert_eq!(station_network(&s.spatial, s.supplier_seg), s.network_b);
    remove_station0(&mut s.universe, &mut s.spatial, s.supplier_seg);

    // Run past the flight's would-be delivery.
    while s.universe.current_tick() <= flight.dst_arrival_tick + 8 {
        s.spatial.tick(&mut s.universe);
    }
    assert_eq!(
        demander_item_count(&s.universe, s.demander_seg),
        before,
        "no cargo fabricated: the straddling A-flight's deposit was swept by the \
         complement sweep, not delivered",
    );
}

/// **Convert arm.** Re-home the DEMANDER (far endpoint) A→B while a PUSH flight
/// it demands has cargo aboard, then remove the demander. The removal walks B
/// and finds nothing; the complement sweep must catch the straddling A-flight,
/// convert it, and carry the cargo home to the alive supplier — else the cargo
/// is lost (the supplier stays debited, no redirect).
///
/// Neuter: with the `AllExcept` complement sweep removed, no carry-home
/// redirect is emitted and the supplier ends BELOW its seed — the
/// `take_bounced_redeposits().len() == 1` + conservation assertions fail.
#[test]
fn removal_after_rehome_converted_push_carries_home() {
    let mut s = build_scenario(SpatialSim::new, 0, 50);
    let flight = dispatch_one_flight(&mut s.universe, &mut s.spatial, 150);
    assert_eq!(flight.direction, FlightDirection::Push);
    let qty = flight.quantity;
    // Advance past pickup so cargo is aboard (supplier debited), before delivery.
    while s.universe.current_tick() <= flight.dispatch_tick {
        s.spatial.tick(&mut s.universe);
    }
    assert!(s.universe.current_tick() < flight.dst_arrival_tick);
    assert_eq!(
        supplier_slot_count(&s.universe, s.supplier_seg),
        50 - qty,
        "cargo aboard (supplier debited)",
    );

    // Re-home the demander A→B, then remove it.
    rehome(&s.universe, &mut s.spatial, s.demander_seg, s.network_b);
    assert_eq!(station_network(&s.spatial, s.demander_seg), s.network_b);
    remove_station0(&mut s.universe, &mut s.spatial, s.demander_seg);

    // The carry-home is composed at the removal and enqueued/broadcast in the
    // next tick's react.
    s.spatial.tick(&mut s.universe);
    let redirects = s.spatial.take_bounced_redeposits();
    assert_eq!(
        redirects.len(),
        1,
        "the complement sweep produced exactly one carry-home redirect",
    );
    let op = redirects[0];
    assert_eq!(op.origin_seg, s.supplier_seg);
    assert_eq!(op.station, SlotBankId::new(0));
    assert_eq!(op.item, ITEM_A);
    assert_eq!(op.qty, qty);
    assert_eq!(op.correlation, flight.request_id);
    assert!(
        s.spatial.take_cargo_dropped().is_empty(),
        "carry-home is recovery, not a drop",
    );

    // The cargo rides home: the supplier returns to its pre-flight stock.
    while s.universe.current_tick() <= op.at_tick {
        s.spatial.tick(&mut s.universe);
    }
    assert_eq!(
        supplier_slot_count(&s.universe, s.supplier_seg),
        50,
        "the cargo rode home — supplier back to its seed (conserved)",
    );
}

// =============================================================================
// Test 3 — the three demand-expiry classes (each non-vacuous under neuter)
// =============================================================================

/// **Class 1 — network-side pending demand.** A demand parked in network A's
/// `pending_demands` (accepted but unschedulable — the supplier's power foot is
/// dead so every dispatch energy-gates) releases its demander reservation via
/// the re-home's class-1 `expire_pending_demands_for_station` sweep.
///
/// Neuter: with the class-1 emission removed the reservation persists past the
/// asserted tick (the parked demand's message already left the segment queue,
/// so the queued-message scrub cannot release it).
#[test]
fn rehome_class1_parked_demand_releases_reservation() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    // DEAD power ⇒ dispatches energy-gate forever, demand parks network-side.
    let (node, net) = add_power_network_in(&mut universe, world, 0);
    let network_a = spatial.add_drone_network();
    let network_b = spatial.add_drone_network();
    let _supplier = build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        node,
        net,
        network_a,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        50,
        cfg,
    );
    let demander_seg = build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        net,
        network_a,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        0,
        cfg,
    );

    // Drive until the demand is parked network-side with a live reservation.
    let mut parked = false;
    for _ in 0..60 {
        spatial.tick(&mut universe);
        let network_pending: usize = spatial
            .drone_networks_iter()
            .map(|(_, arc)| arc.lock().unwrap().pending_demand_count())
            .sum();
        if !pending_correlations(&spatial, demander_seg).is_empty() && network_pending > 0 {
            parked = true;
            break;
        }
    }
    assert!(
        parked,
        "arrangement: a demand parked network-side with a reservation"
    );
    let reserved_before: Vec<RequestId> = pending_correlations(&spatial, demander_seg);

    // Re-home the demander A→B: class-1 sweep expires A's pending demand for it.
    rehome(&universe, &mut spatial, demander_seg, network_b);

    for _ in 0..(spatial.drone_pipeline_delay() + 3) {
        spatial.tick(&mut universe);
    }
    let after = pending_correlations(&spatial, demander_seg);
    for c in &reserved_before {
        assert!(
            !after.contains(c),
            "the class-1 sweep released the parked demand's reservation (corr {c:?})",
        );
    }
}

/// **Class 1b — queued in-window demand.** A demand emitted by demand-gen but
/// still parked in the segment's demand-request queue (pre-collect) releases
/// its reservation via the re-home's both-peer scrub + the class-1b wire cancel.
///
/// Neuter: with the class-1b emission removed, the scrubbed demand's message is
/// gone (so it can never schedule) but its reservation leaks — the released
/// assertion fails.
#[test]
fn rehome_class1b_queued_demand_releases_reservation() {
    let mut s = build_scenario(SpatialSim::new, 0, 50);
    // Drive to the FIRST demand emission and stop — the demand message is still
    // QUEUED on the demander segment (pre-collect): the class-1b window.
    let mut windowed = Vec::new();
    for _ in 0..40 {
        s.spatial.tick(&mut s.universe);
        windowed = s
            .spatial
            .segment_spatial(s.demander_seg)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            .queued_demand_requests_for_network(s.network_a);
        if !windowed.is_empty() {
            break;
        }
    }
    assert!(
        !windowed.is_empty(),
        "arrangement: a demand sitting in the segment queue (pre-collect)",
    );

    rehome(&s.universe, &mut s.spatial, s.demander_seg, s.network_b);

    for _ in 0..(s.spatial.drone_pipeline_delay() + 3) {
        s.spatial.tick(&mut s.universe);
    }
    for (correlation, _) in &windowed {
        assert!(
            !pending_correlations(&s.spatial, s.demander_seg).contains(correlation),
            "a queued in-window demand's reservation released via its class-1b cancel",
        );
    }
}

/// **Class 2 — decided-but-not-yet-enqueued flight.** A flight decided at T−1
/// sits in `pending_outputs`; the demander re-homes in the decide→enqueue
/// window; the class-2 sweep flags a `target_never_enqueued` cancel the T
/// enqueue uses to SUPPRESS the flight (it never ships) while releasing the
/// demander's reservation.
///
/// Neuter: without the class-2 `pending_outputs` sweep the decided flight would
/// enqueue against the old network — `outputs.flights` non-empty and the
/// reservation leaks. The suppression + release assertions fail.
#[test]
fn rehome_class2_decided_flight_suppressed_and_released() {
    // Probe the enqueue tick on an identical run, then replay to one tick short.
    let enqueue_tick = {
        let mut probe = build_scenario(SpatialSim::new, 0, 50);
        run_until_first_flight_tick(&mut probe.universe, &mut probe.spatial, 80)
    };
    let mut s = build_scenario(SpatialSim::new, 0, 50);
    for _ in 0..enqueue_tick {
        s.spatial.tick(&mut s.universe);
    }
    // The decided flight is in pending_outputs; its demand holds a reservation.
    let reserved: Vec<RequestId> = pending_correlations(&s.spatial, s.demander_seg);
    assert!(
        !reserved.is_empty(),
        "the decided flight holds a reservation in the decide→enqueue window",
    );

    // Re-home the demander in the window: class-2 sweep flags the decided flight.
    rehome(&s.universe, &mut s.spatial, s.demander_seg, s.network_b);

    let outputs = s.spatial.tick(&mut s.universe);
    assert!(
        outputs.flights.is_empty(),
        "the decided flight is suppressed — it must never ship after the re-home",
    );
    let flagged: Vec<_> = outputs
        .demand_expirations
        .iter()
        .filter(|c| c.target_never_enqueued)
        .collect();
    assert_eq!(
        flagged.len(),
        1,
        "exactly one target_never_enqueued cancel for the straddling decided flight",
    );
    let apply_at = flagged[0].apply_at_tick;
    while s.universe.current_tick() <= apply_at + 2 {
        s.spatial.tick(&mut s.universe);
    }
    let after = pending_correlations(&s.spatial, s.demander_seg);
    for c in &reserved {
        assert!(
            !after.contains(c),
            "the flagged class-2 cancel released the decided flight's reservation (corr {c:?})",
        );
    }
}

// =============================================================================
// Test 5 — the re-homed membership survives save/restore
// =============================================================================

/// A re-home followed by a save + restore preserves the station's new network
/// membership: `network_ids` rides the whole-`SegmentSpatialState` save, so the
/// re-homed value travels for free with no format change.
#[test]
fn rehome_membership_survives_save_restore() {
    let mut s = build_scenario(SpatialSim::new, 0, 50);
    rehome(&s.universe, &mut s.spatial, s.supplier_seg, s.network_b);
    assert_eq!(station_network(&s.spatial, s.supplier_seg), s.network_b);

    let bytes = s.spatial.to_save_bytes(&s.universe).expect("save");
    let (_restored_universe, restored) = SpatialSim::from_save_bytes(&bytes).expect("restore");
    assert_eq!(
        station_network(&restored, s.supplier_seg),
        s.network_b,
        "the re-homed membership survives save/restore",
    );
    // The demander is unmoved.
    assert_eq!(
        station_network(&restored, s.demander_seg),
        s.network_a,
        "the un-moved demander keeps its placement network",
    );
}
