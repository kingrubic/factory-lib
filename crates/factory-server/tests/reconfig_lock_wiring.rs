//! (#172 P2-b-ii) Server-wiring tests for the supplier reconfiguration lock.
//!
//! P2-b-i proved the spatial mechanism (the scheduler honors an installed
//! lock); these prove the SERVER actually installs/removes a lock on the real
//! scheduled-mutation lifecycle: scheduling a station-slot retype installs one,
//! cancel and apply remove it, and a cross-batch retype reference is rejected.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::{SegmentMutationBatch, StationSpec};
use factory_core::world::{SegmentOp, StationIdRef, Universe};
use factory_protocol::mutation::SegmentMutationRequest;
use factory_server::{
    ClientHandle, DEFAULT_MIN_APPLY_LATENCY, DedicatedServer, ScheduleError, ServerInput,
    ServerOutput,
};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, ItemType, PowerNodeRef, ScheduledMutationHandle, SegmentId, StationGeneration,
    StationId, StationSlotId, WorldId,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

/// A `DedicatedServer` whose segment 0 holds one supply station (`StationId` 0,
/// slot 0 = `supply(ITEM_A)`) seeded into BOTH core and spatial, ready for a
/// scheduled retype.
fn server_with_supply_station() -> (DedicatedServer, WorldId, SegmentId) {
    let mut universe = Universe::new();
    let world = universe.add_world(WorldCoords::default());
    let power_node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let _ = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let mut spatial = SpatialSim::new();
    spatial.add_drone_network();
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Station ops require the spatial paired commit (the bare-commit assertion
    // forbids them on bare paths).
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, true)], cfg)
            .with_energy_buffer_capacity(1000),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: None,
        local_drones: DroneModeConfig::new(1),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, seg_id, batch)
        .unwrap()
        .unwrap();

    let server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );
    (server, world, seg_id)
}

/// An `External`-ref supplier retype `ITEM_A → ITEM_B` on slot 0.
fn retype_op() -> SegmentOp {
    SegmentOp::SetStationSlotItemType {
        station: StationIdRef::existing(StationId::new(0), StationGeneration::ZERO),
        slot: StationSlotId(0),
        item_type: Some(ITEM_B),
    }
}

fn supplier_slot_item_type(server: &DedicatedServer, seg: SegmentId) -> Option<ItemType> {
    server
        .universe()
        .segment(seg)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_item_type(StationId::new(0), StationSlotId(0))
}

#[test]
fn scheduling_supplier_retype_installs_reconfig_lock() {
    let (mut server, world, seg_id) = server_with_supply_station();
    assert_eq!(server.spatial().reconfig_lock_count(), 0);

    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");

    assert_eq!(
        server.spatial().reconfig_lock_count(),
        1,
        "scheduling a supplier-slot retype must install a reconfiguration lock",
    );
}

#[test]
fn cancelling_scheduled_retype_removes_reconfig_lock() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let (handle, _) = server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");
    assert_eq!(server.spatial().reconfig_lock_count(), 1);

    server
        .cancel_scheduled(handle)
        .expect("cancel should succeed");
    assert_eq!(
        server.spatial().reconfig_lock_count(),
        0,
        "cancelling the scheduled retype must remove its reconfiguration lock",
    );
}

#[test]
fn applying_scheduled_retype_prunes_lock_and_retypes_slot() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let delay = DEFAULT_MIN_APPLY_LATENCY;
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], delay)
        .expect("schedule should succeed");
    assert_eq!(server.spatial().reconfig_lock_count(), 1);
    assert_eq!(supplier_slot_item_type(&server, seg_id), Some(ITEM_A));

    // Tick past apply_at (= current + delay); the lock lazy-prunes at the
    // hand-off after apply (enqueue_tick = apply_at + 1).
    for _ in 0..(delay + 2) {
        server.force_tick();
    }

    assert_eq!(
        server.spatial().reconfig_lock_count(),
        0,
        "the lock must be lazy-pruned once the scheduled retype has applied",
    );
    assert_eq!(
        supplier_slot_item_type(&server, seg_id),
        Some(ITEM_B),
        "the scheduled retype must have applied (slot is now ITEM_B)",
    );
}

#[test]
fn cross_batch_reconfig_ref_is_rejected_with_no_partial_install() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let cross_batch_op = SegmentOp::SetStationSlotItemType {
        // References a station created by another scheduled batch — cannot be
        // locked before this batch's accept.
        station: StationIdRef::pending_in_scheduled(ScheduledMutationHandle(999), 0),
        slot: StationSlotId(0),
        item_type: Some(ITEM_B),
    };

    // A VALID external retype precedes the cross-batch op: the reject must
    // happen before ANY lock is installed (two-pass), so the valid op's lock
    // must NOT linger. A regression to one-pass partial installation would
    // leave count == 1 here.
    let err = server
        .schedule_server_mutation(
            world,
            seg_id,
            vec![retype_op(), cross_batch_op],
            DEFAULT_MIN_APPLY_LATENCY,
        )
        .expect_err("cross-batch reconfiguration reference must be rejected");
    assert!(
        matches!(err, ScheduleError::CrossBatchReconfigUnsupported { .. }),
        "expected CrossBatchReconfigUnsupported, got {err:?}",
    );
    assert_eq!(
        server.spatial().reconfig_lock_count(),
        0,
        "a rejected schedule must install NO lock — not even for the valid op preceding the \
         cross-batch one (two-pass: reject before any install)",
    );
}

/// Client-origin schedule path (`handle_client_mutation_impl`) — a distinct
/// install site from the server-origin path. A retype submitted by a
/// world-assigned client installs a lock.
#[test]
fn client_scheduled_retype_installs_reconfig_lock() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let client = ClientHandle(1);
    server.register_client_for_test(client, &[world]);
    assert_eq!(server.spatial().reconfig_lock_count(), 0);

    let outputs = server.process(ServerInput::ClientMutation {
        client,
        request: SegmentMutationRequest {
            request_id: 1,
            segment_id: seg_id,
            operations: vec![retype_op()],
        },
    });

    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::RejectMutation { .. })),
        "a client retype on an owned segment must be accepted, got {outputs:?}",
    );
    assert_eq!(
        server.spatial().reconfig_lock_count(),
        1,
        "a client-scheduled retype must install a reconfiguration lock",
    );
}

/// Disconnect cleanup (`cancel_client_handles` → `cancel_scheduled`) — a
/// disconnecting client's pending scheduled retype is cancelled and its lock
/// removed.
#[test]
fn client_disconnect_removes_reconfig_lock() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let client = ClientHandle(1);
    server.register_client_for_test(client, &[world]);
    server.process(ServerInput::ClientMutation {
        client,
        request: SegmentMutationRequest {
            request_id: 1,
            segment_id: seg_id,
            operations: vec![retype_op()],
        },
    });
    assert_eq!(server.spatial().reconfig_lock_count(), 1);

    server.process(ServerInput::ClientDisconnected { client });
    assert_eq!(
        server.spatial().reconfig_lock_count(),
        0,
        "disconnecting the client cancels its pending retype and removes the lock",
    );
}
