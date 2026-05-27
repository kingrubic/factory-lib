//! Integration tests for #118 — substrate-level energy reservation.
//!
//! Exercises the reserve/consume/release flow end-to-end against the
//! production ingress paths (`SpatialSim::enqueue_flight_events` and
//! the cancel-lane `SpatialSim::cancel`), verifying that
//! `StationPowerBuffers.reserved_energy` accounting tracks queued
//! `PortEnergyWithdraw` effects from commit through apply or cancel.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage};
use factory_core::production::FactoryArrays;
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, StationSpec};
use factory_core::world::segment::Segment;
use factory_spatial::SpatialSim;
use factory_spatial_types::{
    DemandExpired, DroneModeConfig, FlightDirection, FlightDisposition, FlightInfo, GlobalPosition,
    WorldCoords,
};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerConsumerId, RequestId, SegmentId, StationId,
    StationRef, StationSlotId, TransportMode,
};

const ITEM_A: ItemType = 1;

/// Build a minimal two-segment topology with a supplier station on
/// segment 0 and a demander station on segment 1, both attached to the
/// same drone network. The supplier's `energy_buffer_capacity` is
/// pre-set; the test then directly bumps the row to the requested level
/// via `power_buffers_mut().add_energy(...)` to bypass charging.
fn setup_supplier_demander(
    supplier_energy: u32,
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
        local_drones: DroneModeConfig::new(8),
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
    energy_cost: u32,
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
        quantity: 1,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + 2,
        return_tick: dispatch_tick + 4,
    }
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

/// Enqueue → reserve happy path: a single in-flight reservation drops
/// `available_energy` by `energy_cost` while leaving raw `buffer_level`
/// unchanged. After the dispatch tick fires, both columns drop by
/// `energy_cost`.
#[test]
fn reservation_lifecycle_through_apply() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, cid) =
        setup_supplier_demander(1000);

    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (1000, 1000)
    );

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 300, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Post-enqueue: substrate-level reservation taken; buffer raw
    // unchanged, available drops by energy_cost.
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (1000, 700)
    );

    // Tick through dispatch — the queued PortEnergyWithdraw should
    // apply and decrement both buffer_level and reserved_energy.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (700, 700)
    );
}

/// Multiple in-flight reservations accumulate; total reserved equals
/// the sum of in-flight `energy_cost`s.
#[test]
fn multiple_reservations_sum_correctly() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, cid) =
        setup_supplier_demander(2000);

    let current = universe.current_tick();
    let dispatch_tick = current + 5;
    let costs = [200, 350, 450];

    for (i, cost) in costs.iter().enumerate() {
        let flight = synthetic_flight(
            supplier_seg,
            demander_seg,
            dispatch_tick,
            *cost,
            i as u16 + 1,
        );
        spatial.enqueue_flight_events(&universe, &flight);
    }

    let total: u32 = costs.iter().sum();
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (2000, 2000 - total)
    );

    // All flights fire on the same dispatch_tick — final state should
    // be buffer = 2000 - total, reserved = 0.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (2000 - total, 2000 - total)
    );
}

/// Cancel before dispatch_tick releases the reservation. The unfired
/// `PortEnergyWithdraw` is swept by `SpatialSim::cancel`, and the
/// sweep loop's `release_energy_reservation` call returns the qty to
/// `available_energy`.
#[test]
fn cancel_before_dispatch_releases_reservation() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, cid) =
        setup_supplier_demander(1000);

    let current = universe.current_tick();
    // Apply delay must put dispatch a few ticks ahead so we can fit a
    // cancel apply in between.
    let dispatch_tick = current + 5;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 400, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (1000, 600)
    );

    // Queue a cancel for an early apply tick (before dispatch).
    let cancel_apply_tick = current + 1;
    spatial.queue_cancel(factory_core::drone::effect::CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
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

    // Tick until cancel fires (BEFORE dispatch_tick). Cancel sweeps
    // PortEnergyWithdraw and calls release_energy_reservation.
    while universe.current_tick() < cancel_apply_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert!(
        universe.current_tick() <= dispatch_tick,
        "cancel must fire before dispatch"
    );
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (1000, 1000),
        "cancel-time release should return reservation to available"
    );

    // A subsequent flight can now reserve against the freed budget.
    let flight2 = synthetic_flight(supplier_seg, demander_seg, dispatch_tick + 5, 800, 2);
    spatial.enqueue_flight_events(&universe, &flight2);
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (1000, 200)
    );
}

/// Cancel AFTER `PortEnergyWithdraw` has applied is a no-op on the
/// reservation column (sweep finds the entry already drained). The
/// buffer was already debited; `reserved_energy` is already 0.
#[test]
fn cancel_after_apply_no_op_on_reservation() {
    let (mut universe, mut spatial, supplier_seg, demander_seg, cid) =
        setup_supplier_demander(1000);

    let current = universe.current_tick();
    let dispatch_tick = current + 2;
    let flight = synthetic_flight(supplier_seg, demander_seg, dispatch_tick, 300, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Tick past dispatch so consume_amount fires.
    while universe.current_tick() < dispatch_tick + 1 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (700, 700)
    );

    // Now cancel — the substrate Withdraw is no longer queued, so
    // sweep finds nothing of `EffectKind::EnergyWithdraw` to release.
    let cancel_apply_tick = universe.current_tick() + 1;
    spatial.queue_cancel(factory_core::drone::effect::CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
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
    // No change: buffer was already debited by the apply, no
    // reservation to release.
    assert_eq!(
        supplier_buffer_pair(&universe, supplier_seg, cid),
        (700, 700)
    );
}

// Suppress unused warnings for type re-exports above.
#[allow(dead_code)]
fn _force_link(_d: DemandExpired) {}
