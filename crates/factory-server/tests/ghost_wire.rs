//! Integration tests for the server-side schedule/apply path of the
//! client-originated **ghost placement** wire op (GH #189 G2b).
//!
//! Structural sibling of `spatial_mutation_wire.rs` (the
//! `SpatialSegmentOp::SetStationDroneCount` suite): same `Setup`/`setup(n)`
//! harness shape, same `ServerInput::ClientAddonMutation` drive, same
//! `BroadcastAddonScheduled` / `RejectAddonMutation` reads, and the same
//! `decode_addon_frame::<SpatialTick>` extraction out of the per-client
//! `SendAddonTick` frames. The ghost family rides the same tag-0
//! `SPATIAL_ADDON_TAG` via the `SpatialAddon*` discriminated wrappers, so the
//! wrap/unwrap helpers below mirror the spatial `seg_*` helpers.
//!
//! Covered scenarios:
//! - Request → schedule → broadcast (`GhostMutationScheduled`).
//! - Apply at `apply_at_tick`: `SpatialTick.ghost_mutations_applied` carries the
//!   `AppliedGhostMutation`; the build queue + per-segment `GhostArrays` row land.
//! - Per-op best-effort: a bogus-segment op fails (UnknownSegment), the valid op
//!   still places.
//! - Schedule-time `Unauthorized` rejection (world the client does not own).
//! - Apply-time world-missing → `BroadcastCancelled(ApplyFailed)`, no apply.
//!
//! The `NetworkedClient` stubs of the spatial template are dropped here — these
//! tests assert against `server.spatial()` + the wire outputs only, never a
//! driven client, so the harness keeps just the `ClientHandle` for broadcast
//! routing (GH #190).

use factory_addon_types::{AlignedVec, decode_addon_frame, encode_addon_frame};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::{ConstructionSpec, Universe};
use factory_drone::mutation::{
    AppliedGhostMutation, GhostMutationRejected, GhostMutationRejectionReason,
    GhostMutationRequest, GhostMutationScheduled, GhostOp, SpatialAddonRejected,
    SpatialAddonRequest, SpatialAddonScheduled,
};
use factory_drone::{CONSTRUCTION_BUILD_TICKS, GhostId, SPATIAL_ADDON_TAG};
use factory_drone_protocol::SpatialTick;
use factory_protocol::CancellationReason;
use factory_protocol::mutation::UniverseOp;
use factory_server::{ClientHandle, DedicatedServer, ServerInput, ServerOutput};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{SegmentId, WorldId};

// ---------------------------------------------------------------------------
// Tag-0 ghost addon-frame wrap/unwrap helpers (GH #189 G2)
// ---------------------------------------------------------------------------
// Mirror the spatial `seg_*` helpers: the tag-0 payload carries the
// `SpatialAddon*` enum-discriminant prefix, so a ghost request/response must be
// wrapped in the `Ghost` arm. These tests only ever produce/consume the `Ghost`
// variant.

fn ghost_request_frame(req: GhostMutationRequest) -> AlignedVec {
    encode_addon_frame(&SpatialAddonRequest::Ghost(req))
}

fn decode_ghost_scheduled(payload: &[u8]) -> GhostMutationScheduled {
    match decode_addon_frame::<SpatialAddonScheduled>(payload).unwrap() {
        SpatialAddonScheduled::Ghost(g) => g,
        _ => panic!("expected Ghost scheduled"),
    }
}

fn decode_ghost_rejected(payload: &[u8]) -> GhostMutationRejected {
    match decode_addon_frame::<SpatialAddonRejected>(payload).unwrap() {
        SpatialAddonRejected::Ghost(r) => r,
        _ => panic!("expected Ghost rejected"),
    }
}

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

/// Trimmed sibling of the spatial template's `setup`: a ghost only needs a
/// segment in a world, so the station / power / drone-network plumbing is
/// dropped. Returns the server, the registered client handles, the segment id,
/// and the world id.
struct Setup {
    server: DedicatedServer,
    clients: Vec<ClientHandle>,
    segment_id: SegmentId,
    world_id: WorldId,
}

fn setup(num_clients: usize) -> Setup {
    let mut universe = Universe::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Storage-only, station-empty segment — all a ghost placement needs is a
    // live segment whose `world_for_segment` resolves to `world`.
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);

    // Same floor (3) the spatial template uses ⇒ apply_at_tick == accepted + 3.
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

/// Decodes the originating client's `SpatialTick` out of this tick's
/// `SendAddonTick` frame and returns its `ghost_mutations_applied` list (empty
/// when the client got no frame, or its frame carried no ghost applies).
fn ghost_applied_for_client(
    outputs: &[ServerOutput],
    client: ClientHandle,
) -> Vec<AppliedGhostMutation> {
    outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::SendAddonTick {
                client: c,
                tag,
                payload,
            } if *c == client && *tag == SPATIAL_ADDON_TAG => Some(
                decode_addon_frame::<SpatialTick>(payload)
                    .unwrap()
                    .ghost_mutations_applied
                    .to_vec(),
            ),
            _ => None,
        })
        .unwrap_or_default()
}

/// Finds the `GhostMutationScheduled` broadcast addressed to `client`.
fn find_ghost_scheduled(
    outputs: &[ServerOutput],
    client: ClientHandle,
) -> Option<GhostMutationScheduled> {
    outputs.iter().find_map(|o| match o {
        ServerOutput::BroadcastAddonScheduled {
            recipients,
            tag,
            payload,
        } if recipients.contains(&client) && *tag == SPATIAL_ADDON_TAG => {
            Some(decode_ghost_scheduled(payload))
        }
        _ => None,
    })
}

// =============================================================================
// 1. Request → schedule → broadcast
// =============================================================================

#[test]
fn ghost_request_schedules_and_broadcasts() {
    let mut s = setup(1);
    let client = s.clients[0];

    let request = GhostMutationRequest {
        request_id: 1,
        world_id: s.world_id,
        operations: vec![GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::FluidNode),
            segment: s.segment_id,
            coords: GlobalPosition::at_origin(0, 0),
        }],
    };
    let outputs = s.server.process(ServerInput::ClientAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_request_frame(request),
    });

    let scheduled = find_ghost_scheduled(&outputs, client).expect("schedule broadcast emitted");
    assert_eq!(scheduled.request_id, 1);
    assert_eq!(scheduled.world_id, s.world_id);
    assert_eq!(scheduled.operations.len(), 1);
    // setup() uses min_apply_latency = 3; the request is accepted at tick 0.
    assert_eq!(scheduled.apply_at_tick, scheduled.accepted_at_tick + 3);
    assert!(
        scheduled.handle.is_server_allocated(),
        "handle must be a real server-allocated handle"
    );
}

// =============================================================================
// 2. Apply at apply_tick: SpatialTick applied + build queue + GhostArrays row
// =============================================================================

#[test]
fn ghost_apply_places_at_apply_tick() {
    let mut s = setup(1);
    let client = s.clients[0];

    let request = GhostMutationRequest {
        request_id: 42,
        world_id: s.world_id,
        operations: vec![GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::FluidNode),
            segment: s.segment_id,
            coords: GlobalPosition::at_origin(3, 4),
        }],
    };
    let outputs = s.server.process(ServerInput::ClientAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_request_frame(request),
    });
    let scheduled = find_ghost_scheduled(&outputs, client).expect("schedule broadcast emitted");

    // min_apply_latency = 3: the request (accepted at tick 0) applies on the
    // 3rd force_tick (apply_at_tick = 0 + 3, drained when current_tick advances
    // 2 → 3). Ticks 1 and 2 are lead-in.
    s.server.force_tick();
    s.server.force_tick();
    let tick_outputs = s.server.force_tick();

    // The originating client's SpatialTick carries the one applied ghost.
    let applied = ghost_applied_for_client(&tick_outputs, client);
    assert_eq!(applied.len(), 1, "spatial tick carries the applied ghost");
    let m = &applied[0];
    assert_eq!(m.request_id, 42);
    assert_eq!(m.handle, scheduled.handle);
    assert_eq!(m.world_id, s.world_id);
    assert!(
        m.operation_failures.is_empty(),
        "no per-op failures on the happy path, got {:?}",
        m.operation_failures
    );
    assert_eq!(m.id_mappings.placements.len(), 1);

    // Placement tuple: (op_index, ghost_id, slot_generation).
    let placement = m.id_mappings.placements[0];
    assert_eq!(placement.0, 0, "single op at index 0");
    let ghost_id = placement.1;
    assert_eq!(
        ghost_id,
        GhostId::from_segment(s.segment_id, 0),
        "first placement on this segment allocates sequence 0"
    );
    assert_eq!(placement.2, 0, "fresh slot generation 0");

    // Authoritative server state: the ghost is in the world's build queue.
    assert_eq!(
        s.server
            .spatial()
            .construction()
            .world_build_queue(s.world_id),
        &[ghost_id],
        "the placed ghost is queued for build"
    );

    // The per-segment GhostArrays row exists, with the G1 fixed-timer wake set
    // to apply_tick + CONSTRUCTION_BUILD_TICKS (apply_tick == apply_at_tick).
    let arc = s
        .server
        .spatial()
        .segment_spatial(s.segment_id)
        .expect("segment spatial present");
    let guard = arc.lock().expect("spatial lock");
    let ghosts = guard.ghosts();
    assert_eq!(ghosts.active_count(), 1, "one live ghost row");
    assert_eq!(
        ghosts.wake_at_tick(ghost_id.sequence),
        Some(scheduled.apply_at_tick + CONSTRUCTION_BUILD_TICKS),
        "wake_at_tick = apply_tick + CONSTRUCTION_BUILD_TICKS"
    );
}

// =============================================================================
// 3. Per-op best-effort: a bogus-segment op fails, the valid op still places
// =============================================================================

#[test]
fn ghost_apply_per_op_failure_skips_only_failed_op() {
    let mut s = setup(1);
    let client = s.clients[0];

    // op 0 targets a segment id that does not exist; op 1 targets the real
    // segment. Best-effort per-op: op 0 fails (UnknownSegment), op 1 places.
    let bogus_segment = SegmentId::new(99, 0);
    let request = GhostMutationRequest {
        request_id: 7,
        world_id: s.world_id,
        operations: vec![
            GhostOp::PlaceGhost {
                spec: Box::new(ConstructionSpec::FluidNode),
                segment: bogus_segment,
                coords: GlobalPosition::at_origin(1, 1),
            },
            GhostOp::PlaceGhost {
                spec: Box::new(ConstructionSpec::FluidNode),
                segment: s.segment_id,
                coords: GlobalPosition::at_origin(2, 2),
            },
        ],
    };
    let outputs = s.server.process(ServerInput::ClientAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_request_frame(request),
    });
    let scheduled = find_ghost_scheduled(&outputs, client).expect("schedule broadcast emitted");

    s.server.force_tick();
    s.server.force_tick();
    let tick_outputs = s.server.force_tick();

    let applied = ghost_applied_for_client(&tick_outputs, client);
    assert_eq!(applied.len(), 1);
    let m = &applied[0];
    assert_eq!(m.handle, scheduled.handle);

    // Exactly op 0 failed, with an UnknownSegment reason.
    assert_eq!(m.operation_failures.len(), 1, "only op 0 fails");
    assert_eq!(m.operation_failures[0].0, 0, "the failed op is index 0");
    assert!(
        m.operation_failures[0].1.reason.contains("UnknownSegment"),
        "failed-op reason should name UnknownSegment, got {:?}",
        m.operation_failures[0].1.reason
    );

    // Exactly op 1 placed: id_mappings == [(1, <ghost>, 0)].
    assert_eq!(m.id_mappings.placements.len(), 1);
    let placement = m.id_mappings.placements[0];
    assert_eq!(placement.0, 1, "the placed op is index 1");
    let ghost_id = placement.1;
    assert_eq!(ghost_id, GhostId::from_segment(s.segment_id, 0));
    assert_eq!(placement.2, 0);

    // Only the valid ghost is in the build queue.
    assert_eq!(
        s.server
            .spatial()
            .construction()
            .world_build_queue(s.world_id),
        &[ghost_id],
        "only the valid op's ghost is queued"
    );
    let arc = s
        .server
        .spatial()
        .segment_spatial(s.segment_id)
        .expect("segment spatial present");
    assert_eq!(
        arc.lock().expect("spatial lock").ghosts().active_count(),
        1,
        "exactly one live ghost row (the bogus-segment op placed nothing)"
    );
}

// =============================================================================
// 4. Schedule-time Unauthorized rejection (world the client does not own)
// =============================================================================

#[test]
fn ghost_request_unauthorized_world_rejected() {
    let mut s = setup(1);
    let client = s.clients[0];

    // Add a second world the client is NOT subscribed to. It exists (so the
    // rejection is Unauthorized, not UnknownWorld) but the client owns only
    // `world`, so the world-ownership gate rejects the request.
    let world_b = s
        .server
        .universe_and_spatial_both_mut()
        .0
        .add_world(WorldCoords::new(1, 0, 0));

    let request = GhostMutationRequest {
        request_id: 5,
        world_id: world_b,
        operations: vec![GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::FluidNode),
            segment: s.segment_id,
            coords: GlobalPosition::at_origin(0, 0),
        }],
    };
    let outputs = s.server.process(ServerInput::ClientAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_request_frame(request),
    });

    // Reject is addressed to the originating client only, decoding to
    // GhostMutationRejected { error: Unauthorized }.
    let rejected = outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::RejectAddonMutation {
                client: c,
                tag,
                payload,
            } if *c == client && *tag == SPATIAL_ADDON_TAG => Some(decode_ghost_rejected(payload)),
            _ => None,
        })
        .expect("reject emitted");
    assert_eq!(rejected.request_id, 5);
    assert_eq!(rejected.error, GhostMutationRejectionReason::Unauthorized);

    // No schedule broadcast for a rejected request.
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::BroadcastAddonScheduled { .. })),
        "a rejected request must not broadcast a schedule"
    );
}

// =============================================================================
// 5. Apply-time world-missing → BroadcastCancelled(ApplyFailed), no apply
// =============================================================================

/// Schedule a ghost, then remove its world before `apply_at_tick`. At apply the
/// ghost batch hits `GhostWireApplyError::WorldMissing` (whole-request abort) →
/// `BroadcastCancelled(ApplyFailed)`, and no `AppliedGhostMutation` is emitted.
///
/// World removal rides `UniverseOp::RemoveWorld`, scheduled with delay 0 (clamps
/// up to the floor of 3) so it applies at the same tick as the ghost. Within
/// that tick the Universe phase (RemoveWorld) runs before the Ghost phase, so
/// the world is already gone when the ghost batch applies. The cancel's
/// recipient list is legitimately empty here — the RemoveWorld apply scrubs the
/// world from every client's `assigned_worlds` first — so this asserts the
/// cancel's presence (handle + reason), not its routing.
#[test]
fn ghost_apply_world_missing_aborts() {
    let mut s = setup(1);
    let client = s.clients[0];

    let request = GhostMutationRequest {
        request_id: 11,
        world_id: s.world_id,
        operations: vec![GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::FluidNode),
            segment: s.segment_id,
            coords: GlobalPosition::at_origin(0, 0),
        }],
    };
    let outputs = s.server.process(ServerInput::ClientAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: ghost_request_frame(request),
    });
    let scheduled = find_ghost_scheduled(&outputs, client).expect("schedule broadcast emitted");

    // Schedule the world removal to land on the same apply tick (delay 0 →
    // floor 3 == the ghost's apply_at_tick).
    s.server
        .schedule_server_universe_mutation(
            UniverseOp::RemoveWorld {
                world_id: s.world_id,
            },
            0,
        )
        .expect("schedule RemoveWorld");

    s.server.force_tick();
    s.server.force_tick();
    let tick_outputs = s.server.force_tick();

    // The world is gone (the removal applied this tick).
    assert!(
        s.server.universe().world(s.world_id).is_none(),
        "world removed at apply tick"
    );

    // The ghost batch aborted: a BroadcastCancelled(ApplyFailed) for its handle.
    let cancelled = tick_outputs.iter().any(|o| {
        matches!(
            o,
            ServerOutput::BroadcastCancelled { cancelled, .. }
                if cancelled.handle == scheduled.handle
                    && cancelled.reason == CancellationReason::ApplyFailed
        )
    });
    assert!(
        cancelled,
        "world-missing at apply → BroadcastCancelled(ApplyFailed) for the ghost handle"
    );

    // No ghost was applied.
    let applied = ghost_applied_for_client(&tick_outputs, client);
    assert!(
        applied.iter().all(|m| m.request_id != 11),
        "the aborted ghost must not appear in ghost_mutations_applied"
    );
}
