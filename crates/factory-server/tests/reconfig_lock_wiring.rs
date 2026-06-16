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
    StationId, StationSlotId, Ticks, WorldId,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

/// A `DedicatedServer` whose segment 0 holds one supply station (`StationId` 0,
/// slots 0 and 1, both `supply(ITEM_A)`) seeded into BOTH core and spatial,
/// ready for a scheduled retype. Slot 1 exists so the #174 accept-gate's
/// slot-granularity (a lock on slot 0 leaves slot 1 free) is testable; the
/// #172 tests use slot 0 only and are unaffected.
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
        config: StationConfig::new(
            vec![
                StationSlotConfig::supply(ITEM_A, 100, true),
                StationSlotConfig::supply(ITEM_A, 100, true),
            ],
            cfg,
        )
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

// =====================================================================
// (#174) Player-mutation reconfiguration accept-gate (per-op, best-effort).
// While a slot has a pending reconfiguration (a scheduled retype accepted but
// not yet applied), a conflicting CLIENT op on it is NOT whole-batch-rejected —
// it is flagged on the scheduled wire (`reconfig_rejected`), skipped at apply,
// and surfaces as a per-op `operation_failures` entry, while the rest of the
// batch applies. See docs/claude/reconfiguration-lockout.md.
// =====================================================================

/// An `External`-ref item insertion on `slot` — a player content op that
/// conflicts with a pending reconfiguration on that slot.
fn add_items_op(slot: u32) -> SegmentOp {
    SegmentOp::StationSlotAddItems {
        station: StationIdRef::existing(StationId::new(0), StationGeneration::ZERO),
        slot: StationSlotId(slot),
        quantity: 5,
    }
}

/// The `reconfig_rejected` set the accept-gate stamped on the scheduled wire in
/// `outputs`, or `None` if no segment mutation was scheduled (e.g. it was
/// hard-rejected for an unrelated reason).
fn scheduled_reconfig_rejected(outputs: &[ServerOutput]) -> Option<Vec<(u32, Ticks)>> {
    outputs.iter().find_map(|o| match o {
        ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
            Some(scheduled.reconfig_rejected.clone())
        }
        _ => None,
    })
}

/// Registers a world-assigned client and submits one client mutation batch on
/// segment `seg_id` as `request_id`, returning the `process` outputs.
fn submit_client_batch(
    server: &mut DedicatedServer,
    seg_id: SegmentId,
    world: WorldId,
    request_id: u64,
    ops: Vec<SegmentOp>,
) -> Vec<ServerOutput> {
    let client = ClientHandle(1);
    server.register_client_for_test(client, &[world]);
    server.process(ServerInput::ClientMutation {
        client,
        request: SegmentMutationRequest {
            request_id,
            segment_id: seg_id,
            operations: ops,
        },
    })
}

/// Ticks the server up to `max_ticks`, returning the `(op_index, reason)`
/// `operation_failures` of the first applied segment mutation whose
/// `request_id` matches — i.e. the per-op apply outcome.
fn apply_failures_for_request(
    server: &mut DedicatedServer,
    request_id: u64,
    max_ticks: u32,
) -> Option<Vec<(u32, String)>> {
    for _ in 0..max_ticks {
        for out in server.force_tick() {
            if let ServerOutput::SendTick {
                segment_mutations_applied,
                ..
            } = out
            {
                for applied in segment_mutations_applied.iter() {
                    if applied.request_id == request_id {
                        return Some(
                            applied
                                .operation_failures
                                .iter()
                                .map(|(idx, info)| (*idx, info.reason.clone()))
                                .collect(),
                        );
                    }
                }
            }
        }
    }
    None
}

/// A client content op on a slot with a pending reconfiguration is flagged on
/// the scheduled wire (`reconfig_rejected`) with the reconfig's apply tick — NOT
/// whole-batch-rejected. (The reconfig is server-origin, so it itself bypasses
/// the gate; server at tick 0 ⇒ apply_at == DEFAULT_MIN_APPLY_LATENCY.)
#[test]
fn conflicting_op_marked_reconfig_rejected_on_wire() {
    let (mut server, world, seg_id) = server_with_supply_station();
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");

    let outputs = submit_client_batch(&mut server, seg_id, world, 1, vec![add_items_op(0)]);
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::RejectMutation { .. })),
        "best-effort: the batch is scheduled, not whole-rejected; got {outputs:?}",
    );
    assert_eq!(
        scheduled_reconfig_rejected(&outputs),
        Some(vec![(0, DEFAULT_MIN_APPLY_LATENCY)]),
        "op 0 (on the reconfiguring slot) must be flagged with the reconfig's apply tick; got {outputs:?}",
    );
}

/// Slot-granularity: a client op on a DIFFERENT slot of the same station is not
/// flagged — the lock is per-`(station, slot)`, not per-station.
#[test]
fn non_conflicting_slot_op_not_marked() {
    let (mut server, world, seg_id) = server_with_supply_station();
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");

    // slot 0 is reconfiguring; an op on slot 1 must NOT be flagged.
    let outputs = submit_client_batch(&mut server, seg_id, world, 1, vec![add_items_op(1)]);
    assert_eq!(
        scheduled_reconfig_rejected(&outputs),
        Some(vec![]),
        "an op on a non-reconfiguring slot must not be flagged; got {outputs:?}",
    );
}

/// Per-op, not whole-batch: in a mixed batch only the conflicting op is flagged.
#[test]
fn mixed_batch_flags_only_the_conflicting_op() {
    let (mut server, world, seg_id) = server_with_supply_station();
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");

    // Batch: op 0 = fine (slot 1), op 1 = conflicting (slot 0). Only op 1 flagged.
    let outputs = submit_client_batch(
        &mut server,
        seg_id,
        world,
        1,
        vec![add_items_op(1), add_items_op(0)],
    );
    assert_eq!(
        scheduled_reconfig_rejected(&outputs),
        Some(vec![(1, DEFAULT_MIN_APPLY_LATENCY)]),
        "only the conflicting op (index 1) is flagged; the fine op (index 0) is not; got {outputs:?}",
    );
}

/// End-to-end best-effort apply: the flagged op fails at apply with a
/// "reconfiguring" `operation_failures` entry, while the non-conflicting op in
/// the same batch applies (absent from the failures).
#[test]
fn reconfig_rejected_op_fails_at_apply_while_survivor_applies() {
    let (mut server, world, seg_id) = server_with_supply_station();
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], DEFAULT_MIN_APPLY_LATENCY)
        .expect("schedule should succeed");

    // op 0 = add to slot 1 (applies), op 1 = add to slot 0 (reconfiguring → skipped).
    submit_client_batch(
        &mut server,
        seg_id,
        world,
        7,
        vec![add_items_op(1), add_items_op(0)],
    );

    let failures = apply_failures_for_request(&mut server, 7, DEFAULT_MIN_APPLY_LATENCY + 3)
        .expect("the client batch must apply");
    assert!(
        failures
            .iter()
            .any(|(idx, reason)| *idx == 1 && reason.contains("reconfiguring")),
        "the conflicting op (index 1) must fail at apply with a reconfiguring reason; got {failures:?}",
    );
    assert!(
        !failures.iter().any(|(idx, _)| *idx == 0),
        "the non-conflicting op (index 0) must apply (absent from operation_failures); got {failures:?}",
    );
}

/// Window: once the reconfiguration applies (lock pruned), the slot is free and
/// a previously-conflicting op is no longer flagged.
#[test]
fn op_not_marked_after_reconfig_applies() {
    let (mut server, world, seg_id) = server_with_supply_station();
    let delay = DEFAULT_MIN_APPLY_LATENCY;
    server
        .schedule_server_mutation(world, seg_id, vec![retype_op()], delay)
        .expect("schedule should succeed");
    // Tick past apply_at so the retype applies and the lock lazy-prunes.
    for _ in 0..(delay + 2) {
        server.force_tick();
    }
    assert_eq!(
        server.spatial().reconfig_lock_count(),
        0,
        "the lock must be pruned after the reconfiguration applies",
    );

    let outputs = submit_client_batch(&mut server, seg_id, world, 1, vec![add_items_op(0)]);
    assert_eq!(
        scheduled_reconfig_rejected(&outputs),
        Some(vec![]),
        "after the reconfiguration applies the slot is free; the op must not be flagged; got {outputs:?}",
    );
}
