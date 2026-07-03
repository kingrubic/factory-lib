//! GH #191 P1b — the flight-commit power gate, the server-only
//! trip-energy ledger, and the carried drain stamp.
//!
//! The seam under test: `SpatialSim::enqueue_outputs` Pass 1 reads the
//! live station `power_source` link ONCE at the commit position, gates
//! `charge(live) − ledger(outstanding) ≥ trip cost`, stamps the flight
//! (wire payload + network row), and inserts a server-only ledger entry
//! keyed at the drain's apply tick. The drain itself
//! (`CoreEffect::PowerBufferDrain`) fires at the dispatch wave head;
//! the ledger entry retires via the strictly-past `pre_core` sweep.
//!
//! Gate observability rides **zero-quantity probe flights**: a `qty 0`
//! synthetic `FlightInfo` passes the validity / availability /
//! outgoing-cargo passes trivially, so `enqueue_outputs`' returned
//! retired set answers exactly "did the power gate accept this cost".
//!
//! Uses `drone_pipeline_delay = 3` so a committed flight has a real
//! commit→dispatch window (delay 1 collapses it to the same tick) for
//! the in-window probes / retarget / save.

use factory_core::logistics::{RouterArrays, SlotLimitConfig, Storage};
use factory_core::production::FactoryArrays;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::segment::Segment;
use factory_core::world::{SlotBankSpec, Universe};
use factory_core::{port::config::SlotBankConfig, port::config::SlotConfig};
use factory_drone::{FlightInfo, NetworkOutputs, SpatialSim};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotId, TransportMode,
};

use super::super::common::{ITEM_A, add_linked_power_buffer, buffer_charge};
use factory_core::logistics::buffer::ConnectionBufferArrays;

/// Round-trip energy for the pair's (0,0)→(100,0) local geometry under
/// the default cost config (2 J/distance one-way, doubled).
const TRIP_COST: u32 = 400;

/// Two-segment supplier/demander pair with `drone_pipeline_delay = 3`,
/// a linked supplier buffer (capacity = charge = `supplier_energy`),
/// TWO supplier drones (one flies the real flight; one keeps the
/// availability gate open for probes), and exactly ONE shippable batch
/// (`items` in the supply slot) so the real pipeline commits exactly
/// one flight and then goes quiet.
fn setup_windowed_pair(
    supplier_energy: u32,
    items: u16,
) -> (
    Universe,
    SpatialSim,
    SegmentId,
    SegmentId,
    (PowerBufferId, PowerBufferGeneration),
) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::with_pipeline_delay(3);
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = spatial.add_drone_network();

    let mk_segment = |id: SegmentId| {
        Segment::with_id(
            id,
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![Storage::new(100, cfg)],
            ConnectionBufferArrays::new(),
            vec![],
        )
    };
    let supplier_seg_id = SegmentId::new(0, 0);
    spatial
        .add_segment(&mut universe, world, mk_segment(supplier_seg_id))
        .unwrap();
    let demander_seg_id = SegmentId::new(1, 0);
    spatial
        .add_segment(&mut universe, world, mk_segment(demander_seg_id))
        .unwrap();

    let mut supply_batch = SegmentMutationBatch::new();
    supply_batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_A, 100, true)], cfg),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg_id, supply_batch)
        .unwrap()
        .unwrap();

    let mut demand_batch = SegmentMutationBatch::new();
    demand_batch.add_slot_bank(SlotBankSpec {
        config: SlotBankConfig::new(vec![SlotConfig::demand(ITEM_A, 100)], cfg),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(100, 0),
            network_id: drone_net,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(&mut universe, demander_seg_id, demand_batch)
        .unwrap()
        .unwrap();

    let power_source = add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        supplier_seg_id,
        SlotBankId::new(0),
        supplier_energy,
        supplier_energy,
    );

    // Exactly one shippable batch.
    {
        let seg_arc = universe.segment(supplier_seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.port_state_mut()
            .slot_banks_mut()
            .add_items(SlotBankId::new(0), SlotId(0), items);
    }

    (
        universe,
        spatial,
        supplier_seg_id,
        demander_seg_id,
        power_source,
    )
}

/// Ticks until the real pipeline commits its flight; returns the
/// committed `FlightInfo` (captured from the enqueue tick's outputs).
fn tick_until_commit(universe: &mut Universe, spatial: &mut SpatialSim) -> FlightInfo {
    for _ in 0..40 {
        let out = spatial.tick(universe);
        if let Some(f) = out.flights.first() {
            return *f;
        }
    }
    panic!("pipeline never committed a flight");
}

/// Drives a zero-quantity PUSH probe of `cost` through
/// `enqueue_outputs`' commit gate. Returns `true` iff the gate (and the
/// trivially-passing validity/availability/cargo passes) accepted it.
fn power_probe(
    universe: &Universe,
    spatial: &mut SpatialSim,
    supplier_seg: SegmentId,
    demander_seg: SegmentId,
    cost: u32,
    request_idx: u32,
) -> bool {
    let now = universe.current_tick();
    let probe = FlightInfo {
        flight_id: FlightId(9_000 + request_idx),
        request_id: RequestId::from_segment(supplier_seg, 9_000 + request_idx),
        network_id: DroneNetworkId(0),
        src: factory_types::SlotBankRef::new(supplier_seg, SlotBankId::new(0)),
        dst: factory_types::SlotBankRef::new(demander_seg, SlotBankId::new(0)),
        direction: factory_drone::FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity: 0,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: cost,
        dispatch_tick: now.wrapping_add(2),
        dst_arrival_tick: now.wrapping_add(3),
        return_tick: now.wrapping_add(4),
        // The GATE stamps accepted probes — NONE going in.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    };
    let request_id = probe.request_id;
    let mut outputs = NetworkOutputs {
        demand_expirations: vec![],
        flights: vec![probe],
    };
    let retired = spatial.enqueue_outputs(universe, &mut outputs);
    !retired.iter().any(|&(_, _, rid)| rid == request_id)
}

/// The drain debits at the dispatch wave head, not at commit: charge
/// holds the full seed through the commit→dispatch window, then drops
/// by exactly the trip cost.
#[test]
fn trip_drain_debits_at_dispatch_not_commit() {
    let (mut universe, mut spatial, supplier_seg, _demander_seg, (buffer, _gen)) =
        setup_windowed_pair(1_000, 10);

    let flight = tick_until_commit(&mut universe, &mut spatial);
    assert_eq!(flight.energy_cost, TRIP_COST, "pair geometry cost");
    assert_eq!(
        flight.power_source, buffer,
        "the commit stamped the linked buffer onto the wire payload"
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer),
        1_000,
        "no core reservation: charge untouched at commit (#191)"
    );

    // Tick up to (but not into) the dispatch tick: still untouched.
    // `tick()` advances the clock at its tail, so on loop exit
    // `current == dispatch_tick` and the dispatch tick itself has NOT
    // run yet — charge is still whole.
    while universe.current_tick() < flight.dispatch_tick {
        assert_eq!(buffer_charge(&universe, supplier_seg, buffer), 1_000);
        spatial.tick(&mut universe);
    }
    assert_eq!(buffer_charge(&universe, supplier_seg, buffer), 1_000);
    // Run the dispatch tick: its wave head applies the drain.
    spatial.tick(&mut universe);
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer),
        1_000 - TRIP_COST,
        "the whole trip cost leaves at the dispatch-apply tick"
    );
}

/// The commit gate counts the outstanding (committed-but-undrained)
/// ledger against the live charge: inside the window a probe for more
/// than `charge − outstanding` rejects, an exact-remainder probe
/// commits.
#[test]
fn commit_gate_counts_outstanding_ledger() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, (_buffer, _gen)) =
        setup_windowed_pair(1_000, 10);

    let flight = tick_until_commit(&mut universe, &mut spatial);
    assert!(
        universe.current_tick() < flight.dispatch_tick,
        "delay 3 leaves a commit→dispatch window"
    );

    let remaining = 1_000 - TRIP_COST;
    assert!(
        !power_probe(
            &universe,
            &mut spatial,
            supplier_seg,
            demander_seg,
            remaining + 1,
            1,
        ),
        "cost exceeding charge − outstanding must reject (quiet, via the \
         rejected-flight path)"
    );
    assert!(
        power_probe(
            &universe,
            &mut spatial,
            supplier_seg,
            demander_seg,
            remaining,
            2,
        ),
        "the exact uncommitted remainder is spendable"
    );
}

/// The committed drain target is CARRIED, never re-derived: retargeting
/// the station's `power_source` link inside the commit→dispatch window
/// leaves the in-flight trip draining the ORIGINAL buffer.
#[test]
fn carried_stamp_survives_link_retarget() {
    let (mut universe, mut spatial, supplier_seg, _demander_seg, (buffer_a, _gen_a)) =
        setup_windowed_pair(1_000, 10);

    let flight = tick_until_commit(&mut universe, &mut spatial);
    assert_eq!(flight.power_source, buffer_a);

    // Retarget the live link to a fresh buffer inside the window.
    let (buffer_b, _gen_b) = add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        supplier_seg,
        SlotBankId::new(0),
        1_000,
        1_000,
    );
    assert_ne!(buffer_a, buffer_b);

    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer_a),
        1_000 - TRIP_COST,
        "the stamped (original) buffer paid for the trip"
    );
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer_b),
        1_000,
        "the retargeted link never enters an already-committed flight"
    );
}

/// Save/restore inside the commit→dispatch window: the queued drain
/// persists natively (hashed effect queue), and the server-only ledger
/// rebuilds from the stamped flight row — the restored gate still
/// counts the outstanding trip, and the drain still fires once.
#[test]
fn restore_rebuilds_ledger_from_stamps() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, (buffer, _gen)) =
        setup_windowed_pair(1_000, 10);

    let flight = tick_until_commit(&mut universe, &mut spatial);
    assert!(universe.current_tick() < flight.dispatch_tick);

    let bytes = spatial
        .to_save_bytes(&universe)
        .expect("save inside the window");
    drop((universe, spatial));
    let (mut universe, mut spatial) =
        SpatialSim::from_save_bytes(&bytes).expect("restore inside the window");

    let remaining = 1_000 - TRIP_COST;
    assert!(
        !power_probe(
            &universe,
            &mut spatial,
            supplier_seg,
            demander_seg,
            remaining + 1,
            1,
        ),
        "the rebuilt ledger still gates the outstanding committed trip"
    );

    // The persisted drain fires exactly once at its original tick.
    while universe.current_tick() <= flight.dispatch_tick {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer),
        1_000 - TRIP_COST,
        "the queued drain survived the save and debited once"
    );
}

/// Recall inside the window (the #120-symmetric cancel lane): the
/// still-queued drain is swept, the ledger entry drops, charge never
/// moves, and the full charge is immediately re-spendable.
#[test]
fn recall_before_dispatch_frees_committed_energy() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, (buffer, _gen)) =
        setup_windowed_pair(1_000, 10);

    let flight = tick_until_commit(&mut universe, &mut spatial);
    assert!(universe.current_tick() < flight.dispatch_tick);

    spatial.apply_demand_expired(
        &universe,
        &factory_drone::DemandExpired {
            request_id: flight.request_id,
            network_id: flight.network_id,
            flight_id: flight.flight_id,
            demander_segment: demander_seg,
            disposition: factory_drone::FlightDisposition::OwnerKilledOutbound,
            apply_at_tick: universe.current_tick(),
        },
    );

    assert!(
        power_probe(
            &universe,
            &mut spatial,
            supplier_seg,
            demander_seg,
            1_000,
            1,
        ),
        "the recalled trip's ledger entry dropped — full charge spendable again"
    );

    // And the swept drain never fires.
    let past_dispatch = flight.dispatch_tick.wrapping_add(2);
    while universe.current_tick() < past_dispatch {
        spatial.tick(&mut universe);
    }
    // The accepted probe above (cost 1000, dispatch now+2) HAS fired by
    // now — so charge reflects the probe's drain only, proving the
    // recalled flight's 400 was never taken.
    assert_eq!(
        buffer_charge(&universe, supplier_seg, buffer),
        0,
        "only the probe's drain fired; the recalled flight's never did"
    );
}
