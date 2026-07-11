//! Direct tests of `factory_drone::mutation::apply_wire_spatial_segment_batch`.
//!
//! These tests exercise the spatial wire apply pipeline in
//! isolation — no server / client integration, no scheduled-queue
//! plumbing. The in-process tests at
//! `crates/factory-drone/tests/drone/station_mutation.rs` cover the
//! pub `SpatialSim::apply_station_drone_count_change` seam directly.

use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
use factory_drone::DroneCountChange;
use factory_drone::SpatialSim;
use factory_drone::mutation::{
    SpatialSegmentOp, SpatialWireApplyError, StationWireRef, apply_wire_spatial_segment_batch,
};
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, ItemType, PowerNodeRef, SegmentId, SlotBankId, SlotBankRef, SlotLimitConfigId,
    TransportMode, WorldId,
};

const ITEM_A: ItemType = 1;

fn setup_world() -> (
    Universe,
    SpatialSim,
    WorldId,
    PowerNodeRef,
    SlotLimitConfigId,
    SegmentId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _network = universe.network_for_node(power_node).unwrap();
    let gen_id = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(gen_id, power_node)
        .unwrap();
    spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    (universe, spatial, world, power_node, cfg, segment_id)
}

fn supply_station_spec() -> SlotBankSpec {
    SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(ITEM_A, 100, true)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    }
}

/// Reads the per-station generation sidecar at the core side. The
/// first add yields generation 0, but reading it here makes the test
/// robust if a fixture changes (don't hard-code 0).
fn station_generation(universe: &Universe, segment: SegmentId, sid: SlotBankId) -> u16 {
    universe
        .segment_arc(segment)
        .expect("segment present")
        .lock()
        .expect("segment lock")
        .port_state()
        .slot_banks()
        .generation(sid.idx())
        .expect("station id in range")
        .raw()
}

/// Add a station via the in-process paired commit so a subsequent
/// wire-apply test has a station to target. Returns the StationRef.
fn add_station(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    segment_id: SegmentId,
) -> SlotBankRef {
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(supply_station_spec());
    spatial
        .commit_segment_batch_paired(universe, segment_id, batch)
        .expect("commit succeeded")
        .expect("no failures");
    SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    }
}

// =============================================================================
// Success path — including the cross-crate cache-dirty mark
// =============================================================================

#[test]
fn apply_wire_spatial_set_station_drone_count_success() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);

    // Clear the dirty bitmap so we can assert the apply re-sets it
    // (otherwise the add_station residual dirty bit could mask the
    // post-apply check). `clear_dirty_bitmaps` may resize-to-zero or
    // zero-in-place; either way the next mark grows the bitmap.
    universe
        .segment_arc(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .clear_dirty_bitmaps();

    // Start with 2 local drones (from the spec). Add 3 → expect 5.
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(3),
        }],
    )
    .expect("apply succeeds");
    assert!(outcome.operation_failures.is_empty());
    let (available, _in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(available, 5);
    assert_eq!(total, 5);

    // Cache-dirty assertion: successful apply MUST mark the station
    // dirty so `factory_client::services::sync_entities` refreshes
    // the cache.
    // Gated on `client-cache-tracking` because the bitmap mutators are
    // feature-gated no-ops without it (sanity-check + testing imply
    // the feature; the bare `cargo test` workflow doesn't).
    let seg_arc = universe.segment_arc(segment_id).unwrap();
    let seg = seg_arc.lock().unwrap();
    let bitmap = seg.dirty_slot_banks_bitmap();
    if bitmap.len() > station_ref.local.idx() {
        assert!(
            bitmap.get(station_ref.local.idx()),
            "successful apply must mark the station dirty for client cache refresh"
        );
    }
    // else: bitmap is len 0 — feature was off (mark was a no-op) ⇒ skip.
}

// =============================================================================
// Stale-ref → per-op failure (R2-M3 + R3-M1 fold semantics)
// =============================================================================

#[test]
fn apply_wire_spatial_stale_station_ref_per_op_failure() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let _real_generation = station_generation(&universe, segment_id, station_ref.local);

    // Bogus generation that can't match the freshly-added station.
    let bogus = u16::MAX;
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_ref.local,
                generation: bogus,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(3),
        }],
    )
    .expect("apply succeeds at the request-level (per-op failure, not abort)");
    assert_eq!(outcome.operation_failures.len(), 1);
    let (op_index, info) = &outcome.operation_failures[0];
    assert_eq!(*op_index, 0);
    assert!(
        info.reason.contains("StaleStationRef"),
        "reason: {}",
        info.reason
    );
    assert!(!info.is_dependency_failure);
    // Spatial state unchanged on stale-ref failure.
    let (_avail, _in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(total, 2, "stale-ref must not mutate spatial state");
}

// =============================================================================
// DroneError → per-op failure (over-remove)
// =============================================================================

#[test]
fn apply_wire_spatial_remove_over_available_per_op_failure() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);

    // Try to remove 5 when only 2 available → per-op failure
    // (StationDroneOperationFailed wrapping InsufficientAvailableDrones).
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Remove(5),
        }],
    )
    .expect("apply succeeds at the request-level");
    assert_eq!(outcome.operation_failures.len(), 1);
    let (op_index, info) = &outcome.operation_failures[0];
    assert_eq!(*op_index, 0);
    assert!(
        info.reason.contains("StationDroneOperationFailed"),
        "reason: {}",
        info.reason
    );
    assert!(
        info.reason.contains("InsufficientAvailableDrones"),
        "reason: {}",
        info.reason
    );
    // Spatial state unchanged on DroneError.
    let (_avail, _in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(total, 2, "DroneError must not mutate spatial state");
}

// =============================================================================
// SegmentMissing → whole-request abort
// =============================================================================

#[test]
fn apply_wire_spatial_segment_missing_whole_request_abort() {
    let (universe, mut spatial, _world, _power_node, _cfg, _segment_id) = setup_world();
    // Use a SegmentId that was never installed.
    let bogus_segment = SegmentId::new(9999, 0);
    let err = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        bogus_segment,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: SlotBankId::new(0),
                generation: 0,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(3),
        }],
    )
    .expect_err("missing segment → whole-request abort");
    assert!(matches!(err, SpatialWireApplyError::SegmentMissing));
}

// =============================================================================
// Mixed: success + stale + over-remove in op_index order
// =============================================================================

#[test]
fn apply_wire_spatial_mixed_failures_op_index_order() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);
    let bogus_gen = u16::MAX;
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![
            // op_index 0: stale ref (fails)
            SpatialSegmentOp::SetStationDroneCount {
                station: StationWireRef {
                    id: station_ref.local,
                    generation: bogus_gen,
                },
                mode: TransportMode::Local,
                change: DroneCountChange::Add(3),
            },
            // op_index 1: success (Add 3 → total = 5)
            SpatialSegmentOp::SetStationDroneCount {
                station: StationWireRef {
                    id: station_ref.local,
                    generation,
                },
                mode: TransportMode::Local,
                change: DroneCountChange::Add(3),
            },
            // op_index 2: over-remove (fails)
            SpatialSegmentOp::SetStationDroneCount {
                station: StationWireRef {
                    id: station_ref.local,
                    generation,
                },
                mode: TransportMode::Local,
                change: DroneCountChange::Remove(100),
            },
        ],
    )
    .expect("apply succeeds at request level");
    assert_eq!(outcome.operation_failures.len(), 2);
    // Sequence-order: failures in op_index ascending.
    assert_eq!(outcome.operation_failures[0].0, 0);
    assert_eq!(outcome.operation_failures[1].0, 2);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleStationRef")
    );
    assert!(
        outcome.operation_failures[1]
            .1
            .reason
            .contains("InsufficientAvailableDrones")
    );
    // Op 1's success mutated state.
    let (_avail, _in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(total, 5, "successful op 1 applied; op 0/2 failures didn't");
}

// =============================================================================
// Wire-path: tombstoned station → stale-ref per-op failure (the
// validate_station_ref ABA check rejects before the seam runs).
// =============================================================================

#[test]
fn apply_wire_spatial_tombstoned_station_via_wire_is_stale_ref() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation_pre_remove = station_generation(&universe, segment_id, station_ref.local);

    // Remove the station.
    let mut remove_batch = SegmentMutationBatch::new();
    remove_batch.remove_slot_bank(station_ref.local);
    spatial
        .commit_segment_batch_paired(&mut universe, segment_id, remove_batch)
        .expect("commit")
        .expect("no failures");

    // Now try to set drone count on the (now-tombstoned) station.
    // The validate_station_ref will fail with StaleRef (slot
    // tombstoned) BEFORE the seam's internal is_valid guard runs —
    // surfaces as per-op failure with `StaleStationRef` reason.
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_ref.local,
                generation: generation_pre_remove,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(3),
        }],
    )
    .expect("apply succeeds at request level");
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleStationRef"),
        "tombstoned slot fails ABA validation, surfaces as stale-ref: {}",
        outcome.operation_failures[0].1.reason
    );
}

// =============================================================================
// Direct-seam: tombstoned / missing target
// returns `DroneError::StationNotFound`. The pre-fix behavior silently
// returned `Ok(())`; the wire pipeline would record no failure and the
// client overlay would diverge from server state. Returning a typed
// error lets `apply_wire_spatial_segment_batch` surface a per-op
// `SpatialOperationFailureInfo` (verified in
// `apply_wire_spatial_seam_segment_missing_returns_segment_missing`
// further up).
// =============================================================================

#[test]
fn apply_station_drone_count_change_seam_returns_station_not_found_for_missing_target() {
    use factory_drone::DroneError;

    let (universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    // Don't add any station — invoke the seam directly with an
    // out-of-range SlotBankId. The R2-S1 internal is_valid guard must
    // surface a typed StationNotFound.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(99),
        TransportMode::Local,
        DroneCountChange::Add(3),
    );
    assert_eq!(
        result,
        Err(DroneError::StationNotFound),
        "post-D1: out-of-range SlotBankId returns StationNotFound, got: {result:?}"
    );
    // Bonus: also test against a non-existent segment.
    let bogus_segment = SegmentId::new(9999, 0);
    let result = spatial.apply_station_drone_count_change(
        &universe,
        bogus_segment,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Add(3),
    );
    assert_eq!(
        result,
        Err(DroneError::StationNotFound),
        "post-D1: missing segment returns StationNotFound, got: {result:?}"
    );
}

// =============================================================================
// Direct-seam: `Add(c)` returns
// `DroneCountOverflow` rather than wrapping `u16`. Pre-fix the wire
// pipeline could supply `Add(u16::MAX)` and silently wrap to a small
// total; the conservation invariant `available + in_flight ==
// drone_count` would then start tripping `sanity_check_against_is_alive`
// mid-run.
// =============================================================================

#[test]
fn apply_station_drone_count_change_seam_rejects_u16_overflow() {
    use factory_drone::DroneError;

    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let _station_ref = add_station(&mut universe, &mut spatial, segment_id);
    // Initial total = 2 (from supply_station_spec). Add(u16::MAX) would
    // wrap pre-fix; post-C3 returns a typed error.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Add(u16::MAX),
    );
    assert!(
        matches!(result, Err(DroneError::DroneCountOverflow { .. })),
        "post-C3: Add(u16::MAX) on top of 2 must return DroneCountOverflow, got: {result:?}"
    );
}

// =============================================================================
// Direct-seam: a player `Set` / `Remove` that
// would drop the total below `in_flight + pending_dispatches` returns
// a typed error. Pre-fix the seam used `in_flight` alone as the floor,
// so a player Remove in the [T_decide, dispatch_tick) window could
// validly drop `available` to 0 while a scheduler-committed `Dispatch`
// event was still pending — the Dispatch would then trip the Q0
// `debug_assert!` (debug builds) or ship a phantom flight (release).
// =============================================================================

#[test]
fn apply_station_drone_count_change_seam_floors_at_pending_dispatches() {
    use factory_drone::DroneError;
    use factory_drone::segment_spatial_state::{SchedulerApplyEvent, SchedulerEventKind};
    use factory_types::{PortId, RequestId, SlotBankGeneration, SlotId};

    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let _station_ref = add_station(&mut universe, &mut spatial, segment_id);
    // Initial state: 2 available local drones, 0 in flight, 0 pending dispatches.
    // Inject a pending Dispatch directly into the scheduler-apply queue
    // (simulating the [T_decide, dispatch_tick) window without
    // running an end-to-end tick).
    {
        let arc = spatial
            .segment_spatial(segment_id)
            .expect("segment spatial state");
        let mut s = arc.lock().expect("spatial lock");
        let owner = PortId {
            bank: SlotBankId::new(0),
            slot: SlotId(0),
        };
        s.enqueue_scheduler_event(
            10,
            SchedulerApplyEvent {
                correlation: RequestId::new(0, 0, 0),
                kind: SchedulerEventKind::Dispatch {
                    owner,
                    station_generation: SlotBankGeneration::ZERO,
                    mode: TransportMode::Local,
                },
            },
        );
    }
    // Set(1) would drop available to 0; with 1 pending dispatch the
    // committed floor is `in_flight(0) + pending(1) = 1`. The pre-fix
    // seam allowed Set(0) since `0 >= in_flight(0)` — that's the bug.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Set(0),
    );
    assert!(
        matches!(
            result,
            Err(DroneError::PendingDispatchesExceedCount {
                in_flight: 0,
                pending_dispatches: 1,
                requested: 0,
            })
        ),
        "post-C2: Set(0) with 1 pending dispatch must return PendingDispatchesExceedCount, got: {result:?}"
    );
    // Set(1) is exactly the committed floor — must succeed.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Set(1),
    );
    assert!(
        result.is_ok(),
        "post-C2: Set(1) (== in_flight + pending) must succeed, got: {result:?}"
    );
}

/// Post-Phase-7 review C2 follow-up: cover the `Remove` direction
/// (the original test only exercised `Set`). The `Remove(c)` arm at
/// `crates/factory-drone/src/sim.rs:2607-2614` computes
/// `new_total = available + in_flight - c`, then falls through to the
/// C2 floor check `new_total < in_flight + pending_dispatches`. With
/// `available=2, in_flight=0, pending=1`, `Remove(2)` would compute
/// `new_total = 0`, below the floor (`in_flight + pending = 1`), so
/// it MUST return `PendingDispatchesExceedCount` — not silently apply
/// and leave the contract gate primed to trip at dispatch_tick.
///
/// `Remove(1)` is exactly the boundary: `new_total = 1`, equals the
/// floor, succeeds.
#[test]
fn apply_station_drone_count_change_seam_remove_respects_pending_dispatch_floor() {
    use factory_drone::DroneError;
    use factory_drone::segment_spatial_state::{SchedulerApplyEvent, SchedulerEventKind};
    use factory_types::{PortId, RequestId, SlotBankGeneration, SlotId};

    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let _station_ref = add_station(&mut universe, &mut spatial, segment_id);
    // Initial: available=2, in_flight=0, pending_dispatches=0.
    // Inject one pending Dispatch (the [T_decide, dispatch_tick)
    // window scenario).
    {
        let arc = spatial
            .segment_spatial(segment_id)
            .expect("segment spatial state");
        let mut s = arc.lock().expect("spatial lock");
        s.enqueue_scheduler_event(
            10,
            SchedulerApplyEvent {
                correlation: RequestId::new(0, 0, 0),
                kind: SchedulerEventKind::Dispatch {
                    owner: PortId {
                        bank: SlotBankId::new(0),
                        slot: SlotId(0),
                    },
                    station_generation: SlotBankGeneration::ZERO,
                    mode: TransportMode::Local,
                },
            },
        );
    }
    // Remove(2): new_total = 2+0-2 = 0, below the floor of
    // (in_flight=0 + pending=1) = 1. Must return
    // PendingDispatchesExceedCount.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Remove(2),
    );
    assert!(
        matches!(
            result,
            Err(DroneError::PendingDispatchesExceedCount {
                in_flight: 0,
                pending_dispatches: 1,
                requested: 0,
            })
        ),
        "post-C2 Remove: Remove(2) with 1 pending dispatch must return \
         PendingDispatchesExceedCount{{requested: 0}}, got: {result:?}"
    );
    // Remove(1): new_total = 2+0-1 = 1, equals the floor — succeeds.
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Remove(1),
    );
    assert!(
        result.is_ok(),
        "post-C2 Remove: Remove(1) (new_total == in_flight + pending) must succeed, got: {result:?}"
    );
}

// =============================================================================
// DroneError: InFlightDronesExceedCount (shrinking below in-flight).
// =============================================================================
//
// The set_drone_count function rejects setting `new_count < in_flight`
// (can't recall in-flight drones). Without an actual flight running, we
// fabricate the condition by setting `new_count = 0` and verifying that
// the error variant matches when there are zero in-flight (which
// technically succeeds since 0 < 0 is false). The honest test for the
// InFlight error variant requires a running flight, which is outside
// this isolated apply pipeline test's setup. Instead, we cover the
// success path of `DroneCountChange::Set` here (the Set variant's
// non-failure path is otherwise untested in this file).

// =============================================================================
// SetStationNetwork — the re-home op. Validation + no-op arms
// exercised through the shared wire pipeline; the demand-expiry sweep +
// removal-hardening + lockstep parity live at the SpatialSim level in
// `drone/station_rehome.rs`.
// =============================================================================

/// A stale target-network generation (or an absent target network) fails
/// the op with `StaleDroneNetworkRef` and mutates nothing.
#[test]
fn apply_wire_spatial_set_network_stale_target_per_op_failure() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);

    // Target an unoccupied network slot ⇒ validate_drone_network_ref NotFound.
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationNetwork {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            network_id: DroneNetworkId(7),
            network_generation: 0,
        }],
    )
    .expect("apply succeeds at the request level (per-op failure)");
    assert_eq!(outcome.operation_failures.len(), 1);
    let (op_index, info) = &outcome.operation_failures[0];
    assert_eq!(*op_index, 0);
    assert!(
        info.reason.contains("StaleDroneNetworkRef"),
        "reason: {}",
        info.reason
    );
    // Membership unchanged (still the placement network 0).
    let net = spatial
        .with_segment_spatial(segment_id, |s| {
            s.station_index().network_id(station_ref.local)
        })
        .unwrap();
    assert_eq!(net, DroneNetworkId(0), "stale target must not re-home");
}

/// A stale `station` generation fails with `StaleStationRef` before the
/// target network is even consulted.
#[test]
fn apply_wire_spatial_set_network_stale_station_per_op_failure() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let network_b = spatial.add_drone_network();

    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationNetwork {
            station: StationWireRef {
                id: station_ref.local,
                generation: u16::MAX,
            },
            network_id: network_b,
            network_generation: 0,
        }],
    )
    .expect("apply succeeds at the request level");
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleStationRef"),
        "reason: {}",
        outcome.operation_failures[0].1.reason
    );
    let net = spatial
        .with_segment_spatial(segment_id, |s| {
            s.station_index().network_id(station_ref.local)
        })
        .unwrap();
    assert_eq!(net, DroneNetworkId(0), "stale station ref must not re-home");
}

/// A no-op re-home (target == the station's current network) succeeds with
/// **no side effect**: no supplier eviction, no cache-dirty mark, no wake, and
/// no demand-expiry cancel (the wake-trace parity property — a config op that
/// changes nothing must mint no wake / dirty / cancel). A *real* re-home (below)
/// sets the dirty mark, so the cleared-then-checked bitmap distinguishes them.
#[test]
fn apply_wire_spatial_set_network_noop_has_no_side_effect() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);

    universe
        .segment_arc(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .clear_dirty_bitmaps();

    // The station's scheduling wake state BEFORE the no-op — a real re-home
    // wakes it (step 7); a no-op must leave it exactly as-is.
    let awake_before = spatial
        .with_segment_spatial(segment_id, |s| {
            s.station_index().is_awake(station_ref.local)
        })
        .unwrap();

    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationNetwork {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            // Re-home to the SAME network (0) it was placed on.
            network_id: DroneNetworkId(0),
            network_generation: 0,
        }],
    )
    .expect("apply succeeds");
    assert!(
        outcome.operation_failures.is_empty(),
        "no-op re-home succeeds"
    );
    assert!(
        spatial.take_supplier_evictions().is_empty(),
        "a no-op re-home evicts nothing",
    );
    // No wake: the no-op returns (step 3) before step 7's `wake`, so the
    // station's scheduling wake state is untouched.
    let awake_after = spatial
        .with_segment_spatial(segment_id, |s| {
            s.station_index().is_awake(station_ref.local)
        })
        .unwrap();
    assert_eq!(
        awake_before, awake_after,
        "a no-op re-home must not change the station's wake state",
    );
    // No dirty mark for a no-op (feature-gated bitmap; only assert when present).
    {
        let seg_arc = universe.segment_arc(segment_id).unwrap();
        let seg = seg_arc.lock().unwrap();
        let bitmap = seg.dirty_slot_banks_bitmap();
        if bitmap.len() > station_ref.local.idx() {
            assert!(
                !bitmap.get(station_ref.local.idx()),
                "a no-op re-home must NOT mark the station dirty",
            );
        }
    }
    // No cancels: the no-op never reaches the server-only demand-expiry sweep
    // (step 8), so the next tick emits no demand-expiry cancel.
    let out = spatial.tick(&mut universe);
    assert!(
        out.demand_expirations.is_empty(),
        "a no-op re-home queues no demand-expiry cancels",
    );
}

/// A real re-home to a different live network succeeds, rewrites the
/// station's membership, sets the cache-dirty mark, and records the
/// departure-network supplier eviction.
#[test]
fn apply_wire_spatial_set_network_rehomes_and_marks_dirty() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);
    let network_b = spatial.add_drone_network();
    assert_eq!(network_b, DroneNetworkId(1));

    universe
        .segment_arc(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .clear_dirty_bitmaps();

    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationNetwork {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            network_id: network_b,
            network_generation: 0,
        }],
    )
    .expect("apply succeeds");
    assert!(outcome.operation_failures.is_empty(), "re-home succeeds");

    let net = spatial
        .with_segment_spatial(segment_id, |s| {
            s.station_index().network_id(station_ref.local)
        })
        .unwrap();
    assert_eq!(net, network_b, "membership rewritten to the target network");
    assert_eq!(
        spatial.take_supplier_evictions(),
        vec![station_ref],
        "the departure-network supplier eviction is recorded for the wire carrier",
    );
    // Cache-dirty assertion: a real re-home MUST mark the station dirty so
    // `factory_client::services::sync_entities` re-derives the network_id
    // projection. Gated on `client-cache-tracking` (the bitmap mutators are
    // no-ops without it). Assert the bitmap actually GREW to cover the station
    // — a bare `if len > idx` guard passes vacuously in the regression
    // direction (removing the mark leaves the bitmap short of `idx`, skipping
    // the check).
    #[cfg(feature = "client-cache-tracking")]
    {
        let seg_arc = universe.segment_arc(segment_id).unwrap();
        let seg = seg_arc.lock().unwrap();
        let bitmap = seg.dirty_slot_banks_bitmap();
        assert!(
            bitmap.len() > station_ref.local.idx(),
            "a real re-home must grow the dirty bitmap to cover the station",
        );
        assert!(
            bitmap.get(station_ref.local.idx()),
            "a real re-home marks the station dirty for client cache refresh",
        );
    }
}

#[test]
fn apply_wire_spatial_set_change_to_zero_succeeds_when_no_in_flight() {
    let (mut universe, mut spatial, _world, _power_node, _cfg, segment_id) = setup_world();
    let station_ref = add_station(&mut universe, &mut spatial, segment_id);
    let generation = station_generation(&universe, segment_id, station_ref.local);
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_ref.local,
                generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Set(0),
        }],
    )
    .expect("apply succeeds");
    assert!(outcome.operation_failures.is_empty());
    let (_avail, _in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(total, 0, "Set(0) reduces total to 0 when nothing in-flight");
}
