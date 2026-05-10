//! Phase 1.6D — focused integration tests for the new
//! [`FlightInfo`] apply-queue + [`Universe::active_flights`] surface
//! introduced by the Phase 1.6 (Path B) drone-wire consolidation.
//!
//! These tests gate the wire break in Phase 1.6E. They exercise:
//!
//! * the active-flights registry's upsert / lookup / status-mutation
//!   API and its tick-based auto-cleanup;
//! * [`Universe::apply_demand_expired`] across each
//!   [`FlightDisposition`] arm, asserting the disposition matrix in
//!   `docs/claude/drone-subsystem.md` §"Phase 1.6 (Path B)" is wired
//!   up faithfully (status mutates, Converted re-queues `Return` at
//!   `new_return_tick`, idempotent when the receiver has already
//!   cleaned up locally);
//! * round-trip from sync_drone_queues into the per-segment apply
//!   queue (covered by the existing `inter_segment` suite which now
//!   runs end-to-end against the new path);
//!
//! Anything that needs full station / power / drone-network plumbing
//! lives in `inter_segment.rs`; the assertions here stay at the
//! universe level so a regression in the registry surface fails a
//! small, fast test.

use factory_core::drone::messages::{
    DemandExpired, FlightDirection, FlightDisposition, FlightInfo,
};
use factory_core::world::{FlightStatus, Universe};
use factory_types::{
    DroneNetworkId, FlightId, GlobalPosition, RequestId, SegmentId, StationId, StationRef,
    StationSlotId, TransportMode,
};

fn sample_flight(flight_id: FlightId, src_seg: SegmentId, dst_seg: SegmentId) -> FlightInfo {
    FlightInfo {
        flight_id,
        request_id: RequestId::from_segment(dst_seg, flight_id.0),
        network_id: DroneNetworkId(0),
        src: StationRef {
            segment: src_seg,
            local: StationId::new(0),
        },
        dst: StationRef {
            segment: dst_seg,
            local: StationId::new(0),
        },
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 1,
        quantity: 10,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(50, 0),
        energy_cost: 100,
        dispatch_tick: 5,
        dst_arrival_tick: 10,
        return_tick: 20,
    }
}

#[test]
fn active_flights_register_lookup_and_iterate() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight_a = sample_flight(FlightId(1), src, dst);
    let flight_b = sample_flight(FlightId(2), src, dst);

    universe.upsert_active_flight(flight_a);
    universe.upsert_active_flight(flight_b);

    assert!(universe.flight(DroneNetworkId(0), FlightId(1)).is_some());
    assert!(universe.flight(DroneNetworkId(0), FlightId(2)).is_some());
    assert!(universe.flight(DroneNetworkId(0), FlightId(99)).is_none());

    let entries: Vec<_> = universe.active_flights().collect();
    assert_eq!(entries.len(), 2);
    // Iteration order is `(network_id, flight_id)`-ascending — flight_id 1 before 2.
    assert_eq!(entries[0].flight.flight_id, FlightId(1));
    assert_eq!(entries[1].flight.flight_id, FlightId(2));
    assert!(entries.iter().all(|e| e.status == FlightStatus::Active));
}

#[test]
fn cleanup_completed_flights_drops_past_return_with_margin() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    // return_tick = 20.
    let flight = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(flight);

    // current=21, margin=4 ⇒ cutoff=17; 20 > 17 retains.
    universe.cleanup_completed_flights(21, 4);
    assert!(universe.flight(DroneNetworkId(0), FlightId(1)).is_some());

    // current=24, margin=4 ⇒ cutoff=20; 20 > 20 is false ⇒ drop.
    universe.cleanup_completed_flights(24, 4);
    assert!(universe.flight(DroneNetworkId(0), FlightId(1)).is_none());
}

#[test]
fn cleanup_completed_flights_uses_new_return_tick_for_converted() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    // return_tick = 20; Converted extends it to 100.
    let flight = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(flight);
    universe.update_flight_status(
        DroneNetworkId(0),
        FlightId(1),
        FlightStatus::ConvertedReturning {
            new_return_tick: 100,
        },
    );

    // At current=24 / margin=4 the original return_tick would have
    // expired the entry; the converted new_return_tick=100 keeps it.
    universe.cleanup_completed_flights(24, 4);
    assert!(universe.flight(DroneNetworkId(0), FlightId(1)).is_some());

    // Past the converted tick + margin: drops.
    universe.cleanup_completed_flights(110, 4);
    assert!(universe.flight(DroneNetworkId(0), FlightId(1)).is_none());
}

#[test]
fn apply_demand_expired_owner_killed_outbound_marks_cancelled_idempotent() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 6,
        new_return_tick: None,
    };

    // First apply mutates status.
    universe.apply_demand_expired(dst, &expired);
    let entry = universe.flight(DroneNetworkId(0), FlightId(1)).unwrap();
    assert_eq!(entry.status, FlightStatus::Cancelled);

    // Idempotent: second apply keeps the registry consistent (still
    // Cancelled — already-stamped status doesn't change).
    universe.apply_demand_expired(dst, &expired);
    let entry = universe.flight(DroneNetworkId(0), FlightId(1)).unwrap();
    assert_eq!(entry.status, FlightStatus::Cancelled);
}

#[test]
fn apply_demand_expired_converted_updates_to_converted_returning() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        disposition: FlightDisposition::Converted,
        apply_at_tick: 6,
        new_return_tick: Some(35),
    };

    universe.apply_demand_expired(dst, &expired);
    let entry = universe.flight(DroneNetworkId(0), FlightId(1)).unwrap();
    assert_eq!(
        entry.status,
        FlightStatus::ConvertedReturning {
            new_return_tick: 35
        }
    );
}

#[test]
fn apply_demand_expired_owner_killed_returning_marks_delivery_complete() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        disposition: FlightDisposition::OwnerKilledReturning,
        apply_at_tick: 11,
        new_return_tick: None,
    };

    universe.apply_demand_expired(dst, &expired);
    let entry = universe.flight(DroneNetworkId(0), FlightId(1)).unwrap();
    assert_eq!(entry.status, FlightStatus::DeliveryComplete);
}

#[test]
fn apply_demand_expired_aged_out_with_no_flight_is_noop_on_registry() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let demander = SegmentId::new(0, 0);

    let expired = DemandExpired {
        request_id: RequestId::from_segment(demander, 1),
        network_id: DroneNetworkId(0),
        flight_id: FlightId::NONE,
        disposition: FlightDisposition::AgedOut,
        apply_at_tick: 4,
        new_return_tick: None,
    };

    // No active flight, no segment populated — apply must not panic
    // and must leave the registry empty.
    universe.apply_demand_expired(demander, &expired);
    assert_eq!(universe.active_flights().count(), 0);
}

#[test]
fn apply_due_demand_expirations_drains_only_matching_tick() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight_a = sample_flight(FlightId(1), src, dst);
    let flight_b = sample_flight(FlightId(2), src, dst);
    universe.upsert_active_flight(flight_a);
    universe.upsert_active_flight(flight_b);

    let expired_a = DemandExpired {
        request_id: flight_a.request_id,
        network_id: flight_a.network_id,
        flight_id: flight_a.flight_id,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 7,
        new_return_tick: None,
    };
    let expired_b = DemandExpired {
        request_id: flight_b.request_id,
        network_id: flight_b.network_id,
        flight_id: flight_b.flight_id,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 9,
        new_return_tick: None,
    };

    universe.queue_demand_expired_apply(dst, expired_a);
    universe.queue_demand_expired_apply(dst, expired_b);

    // Tick 7 fires only the first cancellation.
    universe.apply_due_demand_expirations(7);
    assert_eq!(
        universe
            .flight(DroneNetworkId(0), FlightId(1))
            .unwrap()
            .status,
        FlightStatus::Cancelled
    );
    assert_eq!(
        universe
            .flight(DroneNetworkId(0), FlightId(2))
            .unwrap()
            .status,
        FlightStatus::Active
    );

    // Tick 9 fires the second.
    universe.apply_due_demand_expirations(9);
    assert_eq!(
        universe
            .flight(DroneNetworkId(0), FlightId(2))
            .unwrap()
            .status,
        FlightStatus::Cancelled
    );

    // No-op for a tick with no queued entries.
    universe.apply_due_demand_expirations(100);
}

#[test]
fn drone_apply_delay_clamped_to_floor_of_one() {
    let mut universe = Universe::new_sequential();
    let _ = universe.add_world(factory_types::WorldCoords::default());

    universe.set_drone_apply_delay(0);
    assert_eq!(universe.drone_apply_delay(), 1);

    universe.set_drone_apply_delay(7);
    assert_eq!(universe.drone_apply_delay(), 7);
}
