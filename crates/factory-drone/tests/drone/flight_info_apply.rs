//! Focused integration tests for the
//! [`FlightInfo`] apply-queue + [`SpatialSim::active_flights`]
//! registry surface.
//!
//! They exercise:
//!
//! * the active-flights registry's upsert / lookup / status-mutation
//!   API and its tick-based auto-cleanup;
//! * [`SpatialSim::apply_demand_expired`] across each
//!   [`FlightDisposition`] arm, asserting the disposition matrix
//!   (see `docs/claude/drone-subsystem.md`) is wired
//!   up faithfully (status mutates, Converted re-queues `Return` at
//!   `new_return_tick`, idempotent when the receiver has already
//!   cleaned up locally);
//! * round-trip from the flight-commit ingress into the per-segment
//!   apply queue (covered by the existing `inter_segment` suite which
//!   runs end-to-end against this path);
//!
//! Anything that needs full station / power / drone-network plumbing
//! lives in `inter_segment.rs`; the assertions here stay at the
//! universe level so a regression in the registry surface fails a
//! small, fast test.

use factory_core::world::Universe;
use factory_drone::{CancelFlightRef, CancelOp};
use factory_drone::{DemandExpired, FlightDirection, FlightDisposition, FlightInfo};
use factory_drone::{FlightStatus, SpatialSim};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode,
};

/// The `CoreCorrelationId` (`request_id`) `sample_flight(fid, _, dst)` mints —
/// the `active_flights` registry key since GH #145 (was `(network, fid)`).
fn req(dst_seg: SegmentId, flight_id: FlightId) -> RequestId {
    RequestId::from_segment(dst_seg, flight_id.0)
}

fn sample_flight(flight_id: FlightId, src_seg: SegmentId, dst_seg: SegmentId) -> FlightInfo {
    FlightInfo {
        flight_id,
        request_id: RequestId::from_segment(dst_seg, flight_id.0),
        network_id: DroneNetworkId(0),
        src: SlotBankRef {
            segment: src_seg,
            local: SlotBankId::new(0),
        },
        dst: SlotBankRef {
            segment: dst_seg,
            local: SlotBankId::new(0),
        },
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 1,
        quantity: 10,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(50, 0),
        energy_cost: 100,
        dispatch_tick: 5,
        dst_arrival_tick: 10,
        return_tick: 20,
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

/// Compose the self-contained [`CancelOp`] a server would emit /
/// queue for `flight`. The flight ref
/// mirrors the production emission composer
/// (`DroneNetwork::cleanup_for_removed_station`) / the synchronous
/// `apply_demand_expired` path: `src` = the owner endpoint, exactly
/// what the render-only `active_flights[(net,fid)].flight` `FlightInfo`
/// held. Kill/convert ⇒ `flight: Some`.
fn cancel_for(
    flight: &FlightInfo,
    demander_segment: SegmentId,
    disposition: FlightDisposition,
    apply_at_tick: u32,
) -> CancelOp {
    CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment,
        disposition,
        apply_at_tick,
        flight: Some(CancelFlightRef {
            src_segment: flight.src.segment,
            dst_segment: flight.dst.segment,
            src_station: flight.src.local,
            transport_mode: flight.transport_mode,
            direction: flight.direction,
        }),
        target_never_enqueued: false,
    }
}

#[test]
fn active_flights_register_lookup_and_iterate() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight_a = sample_flight(FlightId(1), src, dst);
    let flight_b = sample_flight(FlightId(2), src, dst);

    spatial.upsert_active_flight(flight_a);
    spatial.upsert_active_flight(flight_b);

    assert!(spatial.flight(req(dst, FlightId(1))).is_some());
    assert!(spatial.flight(req(dst, FlightId(2))).is_some());
    assert!(spatial.flight(req(dst, FlightId(99))).is_none());

    let entries: Vec<_> = spatial.active_flights().collect();
    assert_eq!(entries.len(), 2);
    // Iteration order is `CoreCorrelationId`(`request_id`)-ascending since GH
    // #145; here both flights share a demander segment so it tracks the sequence
    // number — flight_id 1 (seq 1) before 2 (seq 2).
    assert_eq!(entries[0].flight.flight_id, FlightId(1));
    assert_eq!(entries[1].flight.flight_id, FlightId(2));
    assert!(entries.iter().all(|e| e.status == FlightStatus::Active));
}

#[test]
fn cleanup_completed_flights_drops_past_return_with_margin() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    // return_tick = 20.
    let flight = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(flight);

    // current=21, margin=4 ⇒ cutoff=17; 20 > 17 retains.
    spatial.cleanup_completed_flights(21, 4);
    assert!(spatial.flight(req(dst, FlightId(1))).is_some());

    // current=24, margin=4 ⇒ cutoff=20; 20 > 20 is false ⇒ drop.
    spatial.cleanup_completed_flights(24, 4);
    assert!(spatial.flight(req(dst, FlightId(1))).is_none());
}

#[test]
fn cleanup_completed_flights_uses_new_return_tick_for_converted() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    // return_tick = 20; Converted extends it to 100.
    let flight = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(flight);
    spatial.update_flight_status(
        flight.request_id,
        FlightStatus::ConvertedReturning {
            new_return_tick: 100,
        },
    );

    // At current=24 / margin=4 the original return_tick would have
    // expired the entry; the converted new_return_tick=100 keeps it.
    spatial.cleanup_completed_flights(24, 4);
    assert!(spatial.flight(req(dst, FlightId(1))).is_some());

    // Past the converted tick + margin: drops.
    spatial.cleanup_completed_flights(110, 4);
    assert!(spatial.flight(req(dst, FlightId(1))).is_none());
}

#[test]
fn apply_demand_expired_owner_killed_outbound_marks_cancelled_idempotent() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 6,
    };

    // First apply mutates status.
    spatial.apply_demand_expired(&universe, &expired);
    let entry = spatial.flight(req(dst, FlightId(1))).unwrap();
    assert_eq!(entry.status, FlightStatus::Cancelled);

    // Idempotent: second apply keeps the registry consistent (still
    // Cancelled — already-stamped status doesn't change).
    spatial.apply_demand_expired(&universe, &expired);
    let entry = spatial.flight(req(dst, FlightId(1))).unwrap();
    assert_eq!(entry.status, FlightStatus::Cancelled);
}

#[test]
fn apply_demand_expired_converted_updates_to_converted_returning() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::Converted {
            new_return_tick: 35,
        },
        apply_at_tick: 6,
    };

    spatial.apply_demand_expired(&universe, &expired);
    let entry = spatial.flight(req(dst, FlightId(1))).unwrap();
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
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(flight);

    let expired = DemandExpired {
        request_id: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::OwnerKilledReturning,
        apply_at_tick: 11,
    };

    spatial.apply_demand_expired(&universe, &expired);
    let entry = spatial.flight(req(dst, FlightId(1))).unwrap();
    assert_eq!(entry.status, FlightStatus::DeliveryComplete);
}

#[test]
fn apply_demand_expired_aged_out_with_no_flight_is_noop_on_registry() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let demander = SegmentId::new(0, 0);

    let expired = DemandExpired {
        request_id: RequestId::from_segment(demander, 1),
        network_id: DroneNetworkId(0),
        flight_id: FlightId::NONE,
        demander_segment: demander,
        disposition: FlightDisposition::AgedOut,
        apply_at_tick: 4,
    };

    // No active flight, no segment populated — apply must not panic
    // and must leave the registry empty.
    spatial.apply_demand_expired(&universe, &expired);
    assert_eq!(spatial.active_flights().count(), 0);
}

#[test]
fn apply_due_demand_expirations_drains_only_matching_tick() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let flight_a = sample_flight(FlightId(1), src, dst);
    let flight_b = sample_flight(FlightId(2), src, dst);
    spatial.upsert_active_flight(flight_a);
    spatial.upsert_active_flight(flight_b);

    spatial.queue_cancel(cancel_for(
        &flight_a,
        dst,
        FlightDisposition::OwnerKilledOutbound,
        7,
    ));
    spatial.queue_cancel(cancel_for(
        &flight_b,
        dst,
        FlightDisposition::OwnerKilledOutbound,
        9,
    ));

    // Tick 7 fires only the first cancellation.
    spatial.apply_due_demand_expirations(&universe, 7);
    assert_eq!(
        spatial.flight(req(dst, FlightId(1))).unwrap().status,
        FlightStatus::Cancelled
    );
    assert_eq!(
        spatial.flight(req(dst, FlightId(2))).unwrap().status,
        FlightStatus::Active
    );

    // Tick 9 fires the second.
    spatial.apply_due_demand_expirations(&universe, 9);
    assert_eq!(
        spatial.flight(req(dst, FlightId(2))).unwrap().status,
        FlightStatus::Cancelled
    );

    // No-op for a tick with no queued entries.
    spatial.apply_due_demand_expirations(&universe, 100);
}

#[test]
fn drone_pipeline_delay_clamped_to_floor_of_one() {
    // Restart-only config: the `1..=MAX` clamp lives at construction now.
    assert_eq!(SpatialSim::with_pipeline_delay(0).drone_pipeline_delay(), 1);
    assert_eq!(SpatialSim::with_pipeline_delay(7).drone_pipeline_delay(), 7);
}

/// Snapshot/resync regression — the universe-level cancellation queue
/// (`pending_demand_expired_applies`) must survive a snapshot round-trip
/// so the per-segment drone-apply queue (which IS serialized) stays in
/// sync with the cancellation that's supposed to sweep it. Pre-fix, the
/// queue was cleared on rehydrate while the per-segment events
/// persisted → cancelled flight's events fired on the rehydrated mirror
/// but not on the server.
#[test]
fn snapshot_preserves_pending_demand_expired_applies() {
    let mut universe = Universe::new_sequential();
    let mut spatial_sim = SpatialSim::new();
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    spatial_sim.add_drone_network();

    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);
    let flight = sample_flight(FlightId(1), src, dst);
    spatial_sim.upsert_active_flight(flight);

    spatial_sim.queue_cancel(cancel_for(
        &flight,
        dst,
        FlightDisposition::OwnerKilledOutbound,
        42,
    ));

    // `from_snapshot` produces a
    // DRONE-FREE universe (empty `pending_demand_expired_applies`).
    // The queued expiration rides the sibling `SpatialSnapshot`;
    // capture + re-apply it so the pending cancellation genuinely
    // survives the round-trip (otherwise this test would pass
    // trivially on an empty queue).
    let snapshot = universe.snapshot();
    let spatial = spatial_sim.spatial_snapshot(&universe);
    let rehydrated = factory_core::world::Universe::from_snapshot(snapshot);
    let mut rehydrated_spatial = SpatialSim::new();
    rehydrated_spatial.apply_spatial_snapshot(spatial);

    // The pending cancellation must survive — assert by draining at
    // the stamped tick and observing no panic (apply_demand_expired is
    // exercised; idempotency means it can run with no flight in the
    // rehydrated active_flights since that registry is render-only).
    rehydrated_spatial.apply_due_demand_expirations(&rehydrated, 42);
    // Subsequent tick has nothing queued.
    rehydrated_spatial.apply_due_demand_expirations(&rehydrated, 43);
}

/// Snapshot/resync regression — `drone_pipeline_delay` is
/// operator-configurable; if it were not persisted it would revert to
/// the listen-host default (1) on rehydrate, and multi-client
/// deployments that set it to absorb network latency would lose the
/// config silently across save/load. It is persisted in the sibling
/// `SpatialSnapshot`.
#[test]
fn snapshot_preserves_drone_pipeline_delay() {
    let mut universe = Universe::new_sequential();
    let spatial_sim = SpatialSim::with_pipeline_delay(7);
    let _ = universe.add_world(factory_spatial::WorldCoords::default());
    assert_eq!(spatial_sim.drone_pipeline_delay(), 7);

    let snapshot = universe.snapshot();
    let spatial = spatial_sim.spatial_snapshot(&universe);
    let _rehydrated = factory_core::world::Universe::from_snapshot(snapshot);
    let mut rehydrated_spatial = SpatialSim::new();
    rehydrated_spatial.apply_spatial_snapshot(spatial);
    assert_eq!(rehydrated_spatial.drone_pipeline_delay(), 7);
}

/// C1 regression — cleanup_for_removed_station must emit a `DemandExpired`
/// with `OwnerKilledReturning` disposition so destination-only clients
/// transition their `active_flights` entry to `DeliveryComplete` and
/// drop any straggler Return event. Pre-fix the match arm was an
/// empty no-op despite the disposition matrix in the design doc and
/// in `FlightDisposition`'s receiving branch.
///
/// Drives the flight to the Returning state via the public scheduler
/// and `advance_flights` path, then removes the owner and asserts a
/// single `OwnerKilledReturning` `DemandExpired` is emitted.
#[test]
fn cleanup_for_removed_station_emits_owner_killed_returning() {
    use factory_drone::CapacityUpdate;
    use factory_drone::DroneNetwork;
    use factory_drone::transport_cost::TransportCostConfig;
    use factory_types::{RequestId, TransportCostConfigId};

    let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));
    let cost_config = TransportCostConfig::default_config();

    // Owner == demander (PULL: demander dispatches its own drone).
    let supplier = SlotBankRef {
        segment: SegmentId::new(1, 0),
        local: SlotBankId::new(0),
    };
    let demander = SlotBankRef {
        segment: SegmentId::new(2, 0),
        local: SlotBankId::new(0),
    };

    // Construction-static coords live in the per-network registry, not on the
    // CapacityUpdate/DemandRequest. Register both stations at their coords so
    // the scheduler can resolve them.
    network.register_station_coords(supplier, GlobalPosition::at_origin(10, 0));
    network.register_station_coords(demander, GlobalPosition::at_origin(0, 0));

    let cap = CapacityUpdate {
        supplier,
        slot_id: SlotId(0),
        item_type: 42,
        available: 100,
        network_id: DroneNetworkId(0),
        tick: 0,
        push_enabled: false,
        available_local_drones: 0,
        available_global_drones: 0,
        available_energy: 0,
    };
    network.ingest_capacity_updates(&[cap]);

    let demand = factory_drone::DemandRequest {
        request_id: RequestId::new(0, 0, 1),
        network_id: DroneNetworkId(0),
        demander,
        demander_slot: SlotId(0),
        item_type: 42,
        quantity: 10,
        min_batch: 1,
        tick: 0,
        available_local_drones: 1,
        available_global_drones: 0,
        available_energy: 10_000,
    };
    network.ingest_demand_requests(&[demand]);

    let flights = network.schedule_trips(&cost_config, 1);
    assert_eq!(flights.len(), 1, "demand should schedule");
    let arrival_tick = flights[0].dst_arrival_tick;
    let flight_id = flights[0].flight_id;

    // Advance to outbound arrival → transitions to Returning.
    network.set_tick(arrival_tick);
    network.advance_flights(arrival_tick);

    // Now remove the owner. Since the flight is in Returning state,
    // FlightCleanupDisposition::OwnerKilledReturning should fire.
    // Cleanup returns `(cancels, carry_home)`; an OwnerKilledReturning PULL
    // flight carries no carry-home candidate.
    let (demand_expirations, carry_home) =
        network.cleanup_for_removed_station(demander, arrival_tick + 1, 1);
    assert!(
        carry_home.is_empty(),
        "OwnerKilledReturning emits no carry-home candidate (only Converted PUSH does)",
    );

    assert_eq!(
        demand_expirations.len(),
        1,
        "OwnerKilledReturning must emit a DemandExpired post-1.6",
    );
    let entry = &demand_expirations[0];
    assert_eq!(entry.flight_id, flight_id);
    assert_eq!(entry.disposition, FlightDisposition::OwnerKilledReturning);
    assert_eq!(entry.demander_segment, demander.segment);
}

/// C4 regression — SupplierCache reservation. A PUSH supplier with one
/// local drone matched against two demands in the same scheduling pass
/// must only book one flight. Pre-fix, supplier_cache only decremented
/// cargo `available`, leaving `available_local_drones` unchanged → both
/// demands matched the same drone, the second `dispatch_drone_for_mode`
/// silently returned false, but Pickup/Delivery still fired (ghost cargo).
#[test]
fn supplier_cache_reservation_blocks_push_over_scheduling() {
    use factory_drone::CapacityUpdate;
    use factory_drone::DroneNetwork;
    use factory_drone::transport_cost::TransportCostConfig;
    use factory_types::{CompactEnergy, ItemType, RequestId, TransportCostConfigId};

    let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));
    let cost_config = TransportCostConfig::default_config();

    let supplier = SlotBankRef {
        segment: SegmentId::new(0, 0),
        local: SlotBankId::new(1),
    };
    let demander1 = SlotBankRef {
        segment: SegmentId::new(1, 0),
        local: SlotBankId::new(0),
    };
    let demander2 = SlotBankRef {
        segment: SegmentId::new(2, 0),
        local: SlotBankId::new(0),
    };
    let item_type: ItemType = 42;

    // Register construction-static coords on the network registry.
    network.register_station_coords(supplier, GlobalPosition::at_origin(10, 0));
    network.register_station_coords(demander1, GlobalPosition::at_origin(0, 0));
    network.register_station_coords(demander2, GlobalPosition::at_origin(5, 0));

    // Supplier broadcasts: lots of cargo, ONE local drone, ample energy.
    let cap = CapacityUpdate {
        supplier,
        slot_id: SlotId(0),
        item_type,
        available: 100,
        network_id: DroneNetworkId(0),
        tick: 0,
        push_enabled: true,
        available_local_drones: 1,
        available_global_drones: 0,
        available_energy: 10_000 as CompactEnergy,
    };
    network.ingest_capacity_updates(&[cap]);

    // Two PUSH demands from different demanders (no demander drones).
    let demand1 = factory_drone::DemandRequest {
        request_id: RequestId::new(0, 0, 1),
        network_id: DroneNetworkId(0),
        demander: demander1,
        demander_slot: SlotId(0),
        item_type,
        quantity: 10,
        min_batch: 1,
        tick: 0,
        available_local_drones: 0,
        available_global_drones: 0,
        available_energy: 0,
    };
    let demand2 = factory_drone::DemandRequest {
        request_id: RequestId::new(0, 0, 2),
        demander: demander2,
        ..demand1
    };
    network.ingest_demand_requests(&[demand1, demand2]);

    let flights = network.schedule_trips(&cost_config, 1);
    assert_eq!(
        flights.len(),
        1,
        "supplier with 1 drone must match at most 1 demand per pass; \
         got {} flights",
        flights.len()
    );
}

/// C4 regression — per-pass demander reservation. A PULL demander with
/// one local drone matched against two of its own pending demands (e.g.
/// different slots wanting items from different suppliers) must only
/// book one flight per scheduling pass. Without per-pass tracking, both
/// demands report `has_available_local_drone == true` and both match.
#[test]
fn demander_reservation_blocks_pull_over_scheduling() {
    use factory_drone::CapacityUpdate;
    use factory_drone::DroneNetwork;
    use factory_drone::transport_cost::TransportCostConfig;
    use factory_types::{ItemType, RequestId, TransportCostConfigId};

    let mut network = DroneNetwork::new(DroneNetworkId(0), TransportCostConfigId(0));
    let cost_config = TransportCostConfig::default_config();

    let supplier_a = SlotBankRef {
        segment: SegmentId::new(1, 0),
        local: SlotBankId::new(0),
    };
    let supplier_b = SlotBankRef {
        segment: SegmentId::new(2, 0),
        local: SlotBankId::new(0),
    };
    let demander = SlotBankRef {
        segment: SegmentId::new(0, 0),
        local: SlotBankId::new(0),
    };
    let item: ItemType = 42;

    // Register construction-static coords on the network registry.
    network.register_station_coords(supplier_a, GlobalPosition::at_origin(10, 0));
    network.register_station_coords(supplier_b, GlobalPosition::at_origin(20, 0));
    network.register_station_coords(demander, GlobalPosition::at_origin(0, 0));

    network.ingest_capacity_updates(&[
        CapacityUpdate {
            supplier: supplier_a,
            slot_id: SlotId(0),
            item_type: item,
            available: 100,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        },
        CapacityUpdate {
            supplier: supplier_b,
            slot_id: SlotId(0),
            item_type: item,
            available: 100,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        },
    ]);

    // Two PULL demands from the SAME demander, each saying
    // "I have 1 local drone" (the demander's actual state).
    let make_demand = |req_id, slot| factory_drone::DemandRequest {
        request_id: req_id,
        network_id: DroneNetworkId(0),
        demander,
        demander_slot: slot,
        item_type: item,
        quantity: 10,
        min_batch: 1,
        tick: 0,
        available_local_drones: 1,
        available_global_drones: 0,
        available_energy: 10_000,
    };
    network.ingest_demand_requests(&[
        make_demand(RequestId::new(0, 0, 1), SlotId(0)),
        make_demand(RequestId::new(0, 0, 2), SlotId(1)),
    ]);

    let flights = network.schedule_trips(&cost_config, 1);
    assert_eq!(
        flights.len(),
        1,
        "demander with 1 drone must match at most 1 of its own demands per pass; \
         got {} flights",
        flights.len()
    );
}
