//! Basic single-client integration coverage for the CLIENT half of the
//! client-originated **ghost placement** wire op.
//!
//! Structural sibling of the spatial-segment client-driving tests in
//! `spatial_mutation_wire.rs` (tests 12–14): a fresh `NetworkedClient` is
//! resync-built from the server's bundles, then driven through the ghost
//! lifecycle. This is deliberately NOT a 2-client lockstep / parity proof
//! (that's the orchestrator's) — it just proves the client path compiles +
//! works end to end:
//!
//! 1. `request_ghost_mutations` pushes an eager `pending_ghost_constructions`
//!    placeholder (handle `None`).
//! 2. The `GhostMutationScheduled` broadcast rebinds the placeholder's handle
//!    and emits `GhostMutationAccepted`.
//! 3. Advancing to `apply_at_tick` applies the placement into the client's
//!    mirror `SpatialSim` (`construction().world_build_queue`).
//! 4. The authoritative `SpatialTick.ghost_mutations_applied` tears the
//!    placeholder down by handle-match.
//!
//! Plus a regression pin (mirroring spatial test 14) for the
//! `drain_pending_cancellations_sim_inner` ghost scan block: a
//! `BroadcastCancelled` for a ghost handle MUST drain `scheduled_ghost`
//! before the apply pass, or the client applies a ghost the server dropped.

use std::sync::Arc;

use factory_addon_types::encode_addon_frame;
use factory_client::{ClientInput, ClientOutput, NetworkedClient};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::{ConstructionSpec, Universe};
use factory_drone::mutation::{
    AppliedGhostMutation, GhostIdMappings, GhostMutationScheduled, GhostOp, SpatialAddonScheduled,
};
use factory_drone::{GhostId, SPATIAL_ADDON_TAG};
use factory_drone_protocol::{DroneSegmentOutputs, SpatialTick};
use factory_protocol::{CancellationReason, Cancelled, ScheduledMutationHandle};
use factory_server::{ClientHandle, DedicatedServer};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{ClientId, ScheduledMutationOrigin, SegmentId, WorldId};

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Setup {
    server: DedicatedServer,
    clients: Vec<ClientHandle>,
    segment_id: SegmentId,
    world_id: WorldId,
}

/// Storage-only, station-empty segment in a single world — all a ghost
/// placement needs is a live segment whose `world_for_segment` resolves to
/// `world`. Same floor (3) the spatial template uses.
fn setup(num_clients: usize) -> Setup {
    let mut universe = Universe::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);

    let mut server = DedicatedServer::with_min_apply_latency(universe, 3);
    let segment_id = {
        let (universe, spatial) = server.universe_and_spatial_both_mut();
        spatial.add_segment(universe, world, segment).unwrap()
    };

    let mut clients = Vec::new();
    for i in 0..num_clients {
        let handle = ClientHandle(i as u64 + 1);
        server.register_client_for_test(handle, &[world]);
        clients.push(handle);
    }

    Setup {
        server,
        clients,
        segment_id,
        world_id: world,
    }
}

/// Drives a fresh `NetworkedClient` through the resync stream so it has the
/// world + segment + spatial-mirror state a ghost apply reads. Mirrors the
/// resync sequence in `spatial_mutation_wire.rs` tests 12–14.
fn resync_client(s: &Setup) -> NetworkedClient {
    let spatial_bundle = factory_server::build_spatial_world_bundle(
        s.server.universe(),
        s.server.sidecar(),
        s.server.spatial(),
        s.world_id,
    )
    .expect("spatial bundle");
    let core_bundle = factory_server::build_world_snapshot_bundle(
        s.server.universe(),
        s.server.sidecar(),
        s.world_id,
    )
    .expect("core bundle");
    let ctx = s.server.universe().universe_context_snapshot();
    let spatial_ctx = factory_server::build_spatial_universe_context_snapshot(
        s.server.universe(),
        s.server.sidecar(),
        s.server.spatial(),
        s.clients[0],
    )
    .expect("spatial ctx");

    let mut client = NetworkedClient::default();
    client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![s.world_id],
        initial_tick: s.server.universe().current_tick(),
    });
    client.process(ClientInput::ReceiveAddonUniverseContext {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&spatial_ctx),
    });
    client.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(ctx),
    });
    let spatial_world = spatial_bundle.world_id;
    client.process(ClientInput::ReceiveAddonWorldSnapshot {
        tag: SPATIAL_ADDON_TAG,
        world: spatial_world,
        payload: Box::new(encode_addon_frame(&spatial_bundle)),
    });
    client.process(ClientInput::ReceiveWorldSnapshot {
        bundle: Box::new(core_bundle),
    });
    client
}

fn ghost_scheduled_frame(scheduled: GhostMutationScheduled) -> factory_addon_types::AlignedVec {
    encode_addon_frame(&SpatialAddonScheduled::Ghost(scheduled))
}

// =============================================================================
// 1. Full client lifecycle: submit → schedule → apply → teardown
// =============================================================================

#[test]
fn client_ghost_placement_full_lifecycle() {
    let s = setup(1);
    let mut client = resync_client(&s);

    let coords = GlobalPosition::at_origin(3, 4);
    let op = GhostOp::PlaceGhost {
        spec: Box::new(ConstructionSpec::FluidNode.into()),
        segment: s.segment_id,
        coords,
    };

    // --- 1. Submit: eager placeholder appears immediately (handle None) ---
    let ack = client
        .world_mut(s.world_id)
        .expect("world present on client")
        .mutations()
        .request_ghost_mutations(vec![op.clone()])
        .expect("ghost submission accepted");
    assert_eq!(
        client.services().pending_ghost_constructions().len(),
        1,
        "one eager ghost placeholder pushed at submit"
    );
    {
        let entry = client
            .services()
            .pending_ghost_constructions()
            .iter()
            .next()
            .expect("placeholder present");
        assert_eq!(entry.segment_id, s.segment_id);
        assert!(entry.handle.is_none(), "handle unbound until the broadcast");
    }
    // The submission also produced an outbound addon-mutation request.
    assert!(
        ack.outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::SendAddonMutationRequest { tag, .. } if *tag == SPATIAL_ADDON_TAG)),
        "submission emits a SendAddonMutationRequest"
    );

    // --- 2. Schedule broadcast: rebind handle + GhostMutationAccepted ---
    let apply_at_tick = client.current_tick() + 1;
    let handle = ScheduledMutationHandle::new(0, 1);
    let scheduled = GhostMutationScheduled {
        request_id: ack.request_id,
        handle,
        origin: ScheduledMutationOrigin::Client(ClientId(1)),
        world_id: s.world_id,
        operations: vec![op.clone()],
        accepted_at_tick: client.current_tick(),
        apply_at_tick,
    };
    let outputs = client.process(ClientInput::ReceiveAddonScheduled {
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_scheduled_frame(scheduled),
    });
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::GhostMutationAccepted { request_id, apply_at_tick: at }
            if *request_id == ack.request_id && *at == apply_at_tick
        )),
        "GhostMutationAccepted emitted for our request, got {outputs:?}"
    );
    {
        let entry = client
            .services()
            .pending_ghost_constructions()
            .iter()
            .next()
            .expect("placeholder still present (not yet applied)");
        assert_eq!(
            entry.handle,
            Some(handle),
            "scheduled broadcast rebinds the placeholder handle"
        );
    }

    // --- 3. Apply at apply_at_tick: placement lands in the build queue ---
    client.tick_sim();
    let ghost_id = GhostId::from_segment(s.segment_id, 0);
    assert_eq!(
        client
            .spatial()
            .construction()
            .world_build_queue(s.world_id),
        &[ghost_id],
        "the client's mirror applied the ghost placement at apply_at_tick"
    );
    assert_eq!(
        client.services().pending_ghost_constructions().len(),
        1,
        "placeholder survives until the authoritative AppliedGhostMutation lands"
    );

    // --- 4. AppliedGhostMutation tears the placeholder down by handle ---
    let applied = AppliedGhostMutation {
        request_id: ack.request_id,
        handle,
        world_id: s.world_id,
        operations: vec![op],
        operation_failures: Vec::new(),
        id_mappings: GhostIdMappings {
            placements: vec![(0, ghost_id, 0)],
        },
    };
    let spatial_tick = SpatialTick {
        ghost_mutations_applied: Arc::from(vec![applied]),
        ..SpatialTick::new_drone_only(client.current_tick(), DroneSegmentOutputs::default())
    };
    let outputs = client.process(ClientInput::ReceiveAddonTick {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&spatial_tick),
    });
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::GhostMutationApplied(a) if a.handle == handle
        )),
        "GhostMutationApplied surfaced for the handle, got {outputs:?}"
    );
    assert_eq!(
        client.services().pending_ghost_constructions().len(),
        0,
        "placeholder torn down by handle-match when the applied stream lands"
    );
}

// =============================================================================
// 2. Regression pin: a ghost cancel drains scheduled_ghost before apply
// =============================================================================
//
// `scheduled_ghost` is a fifth client-side mutation queue driven through an
// apply pass (`apply_scheduled_ghost_mutations_impl`). If
// `drain_pending_cancellations_sim_inner` loses its scheduled_ghost scan
// block, a `BroadcastCancelled` for a ghost handle falls through to the
// unknown-handle arm, leaving the entry to apply on the client after the
// server already dropped it — silent server/client lockstep desync.

#[test]
fn client_cancelled_drains_scheduled_ghost_before_apply() {
    let s = setup(1);
    let mut client = resync_client(&s);

    // Queue a ghost placement with apply_at_tick = tick + 2 so the cancel's
    // cancel_at_tick can be strictly less than apply_at_tick.
    let client_tick = client.current_tick();
    let apply_at_tick = client_tick + 2;
    let handle = ScheduledMutationHandle::new(0, 1);
    let scheduled = GhostMutationScheduled {
        request_id: 7,
        handle,
        origin: ScheduledMutationOrigin::Server,
        world_id: s.world_id,
        operations: vec![GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::FluidNode.into()),
            segment: s.segment_id,
            coords: GlobalPosition::at_origin(1, 1),
        }],
        accepted_at_tick: client_tick,
        apply_at_tick,
    };
    client.process(ClientInput::ReceiveAddonScheduled {
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_scheduled_frame(scheduled),
    });

    // Server cancels and broadcasts. cancel_at_tick strictly < apply_at_tick.
    client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle,
        reason: CancellationReason::ServerRequested,
        cancel_at_tick: apply_at_tick - 1,
    }));

    // Advance to apply_at_tick. The cancel drain runs FIRST inside tick_sim,
    // so the scheduled_ghost entry is gone before the apply pass — no ghost
    // is placed.
    client.tick_sim();
    client.tick_sim();

    assert!(
        client
            .spatial()
            .construction()
            .world_build_queue(s.world_id)
            .is_empty(),
        "cancel drained the scheduled ghost before apply — nothing placed"
    );
}

// =============================================================================
// 3. Regression pin: a cancelled scheduled ghost tears down the originator's
//    eager placeholder (symmetric with pending_constructions on cancel).
// =============================================================================
//
// A cancelled scheduled ghost never produces an `AppliedGhostMutation`, so the
// handle-match teardown in `handle_spatial_tick` never runs; and a
// `BroadcastCancelled` is not a schedule-time reject. Without the
// `pending_ghost_constructions` drop in the post-sync cancellation teardown,
// the originator's placeholder would strand indefinitely.
#[test]
fn client_cancel_drops_originator_ghost_placeholder() {
    let s = setup(1);
    let mut client = resync_client(&s);

    // Submit via the client API so an eager placeholder is pushed.
    let op = GhostOp::PlaceGhost {
        spec: Box::new(ConstructionSpec::FluidNode.into()),
        segment: s.segment_id,
        coords: GlobalPosition::at_origin(2, 2),
    };
    let ack = client
        .world_mut(s.world_id)
        .expect("world present on client")
        .mutations()
        .request_ghost_mutations(vec![op.clone()])
        .expect("ghost submission accepted");
    assert_eq!(client.services().pending_ghost_constructions().len(), 1);

    // Schedule broadcast (ours) rebinds the placeholder to the handle.
    let apply_at_tick = client.current_tick() + 3;
    let handle = ScheduledMutationHandle::new(0, 1);
    let scheduled = GhostMutationScheduled {
        request_id: ack.request_id,
        handle,
        origin: ScheduledMutationOrigin::Client(ClientId(1)),
        world_id: s.world_id,
        operations: vec![op],
        accepted_at_tick: client.current_tick(),
        apply_at_tick,
    };
    client.process(ClientInput::ReceiveAddonScheduled {
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_scheduled_frame(scheduled),
    });
    assert_eq!(
        client
            .services()
            .pending_ghost_constructions()
            .iter()
            .next()
            .and_then(|e| e.handle),
        Some(handle),
        "placeholder rebound to the handle"
    );

    // Server cancels before apply. The sim-phase drain removes the scheduled
    // entry; the post-sync teardown (which only runs on the full `ReceiveTick`
    // path, not the bare `tick_sim`) must drop the placeholder by handle.
    client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle,
        reason: CancellationReason::ServerRequested,
        cancel_at_tick: apply_at_tick - 1,
    }));
    // Drive full client ticks past cancel_at_tick so the post-sync cancellation
    // teardown runs (the sim+post-sync phases both fire on `ReceiveTick`).
    for _ in 0..3 {
        let next = client.current_tick() + 1;
        client.process(ClientInput::ReceiveTick {
            tick: next,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: Arc::from([]),
        });
    }

    assert_eq!(
        client.services().pending_ghost_constructions().len(),
        0,
        "the cancelled ghost's eager placeholder is torn down (not stranded)"
    );
    assert!(
        client
            .spatial()
            .construction()
            .world_build_queue(s.world_id)
            .is_empty(),
        "nothing placed — the scheduled ghost was cancelled before apply"
    );
}
