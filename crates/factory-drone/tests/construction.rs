//! Construction-request (ghost) subsystem behavior tests (GH #189 G1).
//!
//! Covers the `SpatialSim` half of the MVP vertical slice (the server
//! bridge + wire path live in `factory-server`; the 2-client lockstep
//! parity bar is `factory-server`'s `construction_wire` suite):
//!
//! - [`GhostArrays`] SoA allocation: free-list reuse + per-slot generation.
//! - The server-side construction decider: placement → `GhostPlaced`,
//!   fixed-timer → born-config commit-request (fired exactly once),
//!   teardown via `remove_ghost`.
//! - Server-decide ⇄ client-mirror lockstep: a `GhostPlaced` applied to a
//!   mirror via `mirror_apply_ghost_placed` produces byte-identical
//!   `state_hash` to the server's decider placement (and likewise for
//!   teardown).

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::{ConstructionSpec, Universe};
use factory_drone::mutation::{
    GhostIdMappings, GhostIdRef, GhostOp, GhostRefResolutionError, GhostWireApplyError,
    apply_wire_ghost_batch, collect_ghost_referenced_handles, resolve_ghost_cross_batch_refs,
};
use factory_drone::{
    CONSTRUCTION_BUILD_TICKS, ConstructionDronePool, ConstructionEvent, ConstructionFlightArrays,
    GhostArrays, GhostId, GhostState, SpatialSim,
};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{ScheduledMutationHandle, SegmentId, WorldId};

/// A storage-only segment + a freshly-`new()` server `SpatialSim` (no
/// drone networks ⇒ the scheduler is a pure no-op, so a server and a
/// client-mirror tick advance identically apart from the construction
/// decider — exactly what the lockstep test needs).
fn build_universe_with_segment(spatial: &mut SpatialSim) -> (Universe, WorldId, SegmentId) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    (universe, world, segment_id)
}

#[test]
fn ghost_arrays_push_remove_freelist() {
    let mut g = GhostArrays::new();
    assert!(g.is_empty());

    let seg = SegmentId::new(2, 0);
    let s0 = g.push(
        ConstructionSpec::FluidNode,
        GlobalPosition::at_origin(1, 2),
        seg,
        10,
    );
    let s1 = g.push(
        ConstructionSpec::PassiveFluidSource { rate: 5 },
        GlobalPosition::at_origin(3, 4),
        seg,
        20,
    );
    assert_eq!(s0, 0);
    assert_eq!(s1, 1);
    assert_eq!(g.active_count(), 2);
    assert_eq!(g.capacity(), 2);

    // Row getters.
    assert_eq!(g.coords(s0), Some(GlobalPosition::at_origin(1, 2)));
    assert_eq!(g.target_segment(s1), Some(seg));
    assert_eq!(g.wake_at_tick(s0), Some(10));
    assert_eq!(g.wake_at_tick(s1), Some(20));
    assert_eq!(g.spec(s0), Some(&ConstructionSpec::FluidNode));
    assert_eq!(g.generation(s0), Some(0));

    // Remove slot 0; getters now `None`, free-list reuses it on next push
    // with a bumped generation.
    assert!(g.remove(s0));
    assert!(!g.is_active_slot(s0));
    assert_eq!(g.active_count(), 1);
    assert_eq!(g.spec(s0), None);
    // Idempotent re-remove.
    assert!(!g.remove(s0));

    let s2 = g.push(
        ConstructionSpec::PassiveFluidSource { rate: 9 },
        GlobalPosition::at_origin(7, 8),
        seg,
        30,
    );
    assert_eq!(s2, s0, "free-list reuses the tombstoned slot");
    assert_eq!(
        g.generation(s2),
        Some(1),
        "per-slot generation bumped on reuse"
    );
    assert_eq!(g.active_count(), 2);
    assert_eq!(g.capacity(), 2, "reuse did not grow the arrays");

    // Active-sequence iteration yields exactly the live slots.
    let live: Vec<u32> = g.active_sequences().collect();
    assert_eq!(live, vec![0, 1]);
}

#[test]
fn decider_places_fires_timer_once_then_tears_down() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);

    // Request a server-origin placement, then tick: the decider drains it,
    // pushes the row, enqueues the build, and emits `GhostPlaced`.
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode,
        GlobalPosition::at_origin(0, 0),
    );
    let place_tick = universe.current_tick();
    spatial.tick(&mut universe);

    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.placements.len(), 1, "one GhostPlaced this tick");
    assert!(outs.commits.is_empty(), "timer not due yet");
    let (ghost_id, wake_at) = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced {
            ghost_id,
            world: w,
            target_segment,
            wake_at_tick,
            ..
        } => {
            assert_eq!(*w, world);
            assert_eq!(*target_segment, segment_id);
            assert_eq!(ghost_id.originating_segment(), segment_id);
            (*ghost_id, *wake_at_tick)
        }
        other => panic!("expected GhostPlaced, got {other:?}"),
    };
    assert_eq!(wake_at, place_tick + CONSTRUCTION_BUILD_TICKS);
    assert_eq!(spatial.construction().world_build_queue(world), &[ghost_id]);

    // Tick until the fixed timer fires. It must fire exactly once.
    let mut commits = 0usize;
    for _ in 0..CONSTRUCTION_BUILD_TICKS + 2 {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        assert!(outs.placements.is_empty(), "no further placements");
        for commit in outs.commits {
            commits += 1;
            assert_eq!(commit.ghost_id, ghost_id);
            assert_eq!(commit.target_segment, segment_id);
            assert_eq!(commit.world, world);
        }
    }
    assert_eq!(commits, 1, "timer fired exactly once across the window");
    // Still queued (the bridge keeps the ghost until its Add applies).
    assert_eq!(spatial.construction().world_build_queue(world), &[ghost_id]);

    // Teardown (what the bridge / client handle-match runs on Add apply):
    // the row + build-queue entry are gone.
    assert!(spatial.remove_ghost(&universe, ghost_id));
    assert!(
        spatial.construction().world_build_queue(world).is_empty(),
        "build queue cleared on teardown"
    );
    let arc = spatial.segment_spatial(segment_id).unwrap();
    assert_eq!(arc.lock().unwrap().ghosts().active_count(), 0);
}

#[test]
fn server_decide_and_mirror_apply_converge() {
    // Server side: places a ghost via the decider.
    let mut server = SpatialSim::new();
    let (mut u_server, world, segment_id) = build_universe_with_segment(&mut server);
    // Mirror side: identical universe + a client-mirror sim.
    let mut mirror = SpatialSim::new_client_mirror();
    let (mut u_mirror, _world_m, _seg_m) = build_universe_with_segment(&mut mirror);

    // Pre-condition: identical state on both sides.
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "freshly-built server + mirror start byte-identical"
    );

    server.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::PassiveFluidSource { rate: 7 },
        GlobalPosition::at_origin(5, 6),
    );
    server.tick(&mut u_server);
    let outs = server.take_construction_outputs();
    let placed = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced {
            ghost_id,
            world,
            spec,
            coords,
            target_segment,
            wake_at_tick,
        } => (
            *ghost_id,
            *world,
            spec.as_ref().clone(),
            *coords,
            *target_segment,
            *wake_at_tick,
        ),
        other => panic!("expected GhostPlaced, got {other:?}"),
    };

    // Mirror advances the same tick (no drones ⇒ a no-op scheduler), then
    // replays the broadcast placement.
    mirror.tick(&mut u_mirror);
    let (ghost_id, w, spec, coords, target, wake_at) = placed;
    mirror.mirror_apply_ghost_placed(ghost_id, w, spec, coords, target, wake_at);

    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "server decider placement and client mirror_apply converge byte-for-byte"
    );

    // Teardown also converges (the same `remove_ghost` on both sides).
    assert!(server.remove_ghost(&u_server, ghost_id));
    assert!(mirror.remove_ghost(&u_mirror, ghost_id));
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "server + mirror converge after teardown"
    );
}

/// `GhostId` self-locates its originating segment (the build-queue scan +
/// teardown rely on it).
#[test]
fn ghost_id_self_locates_segment() {
    let id = GhostId::from_segment(SegmentId::new(4, 2), 9);
    assert_eq!(id.originating_segment(), SegmentId::new(4, 2));
    assert_eq!(id.sequence, 9);
}

// =============================================================================
// apply_wire_ghost_batch — the G2 shared apply pipeline (GH #189 G2a)
// =============================================================================

fn place(spec: ConstructionSpec, segment: SegmentId, x: i32, y: i32) -> GhostOp {
    GhostOp::PlaceGhost {
        spec: Box::new(spec),
        segment,
        coords: GlobalPosition::at_origin(x, y),
    }
}

/// Happy path: a 2-op `PlaceGhost` batch allocates two sequential ghosts on the
/// segment, enqueues both into the world build queue (ascending `GhostId`
/// order), sets each `wake_at_tick = apply_tick + CONSTRUCTION_BUILD_TICKS`, and
/// returns the allocated `(op_index, ghost_id, generation)` id_mappings in op
/// order.
#[test]
fn apply_wire_ghost_batch_places_and_enqueues() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    let apply_tick = 5;
    let ops = vec![
        place(ConstructionSpec::FluidNode, segment, 1, 2),
        place(
            ConstructionSpec::PassiveFluidSource { rate: 3 },
            segment,
            3,
            4,
        ),
    ];
    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, ops, apply_tick).unwrap();

    assert!(outcome.operation_failures.is_empty());
    let g0 = GhostId::from_segment(segment, 0);
    let g1 = GhostId::from_segment(segment, 1);
    assert_eq!(
        outcome.id_mappings.placements,
        vec![(0, g0, 0), (1, g1, 0)],
        "two placements, op-indexed, sequential slots, generation 0"
    );
    assert_eq!(
        spatial.construction().world_build_queue(world),
        &[g0, g1],
        "both ghosts enqueued in ascending GhostId order"
    );

    let arc = spatial.segment_spatial(segment).unwrap();
    let guard = arc.lock().unwrap();
    let ghosts = guard.ghosts();
    assert_eq!(ghosts.active_count(), 2);
    assert_eq!(ghosts.state(0), Some(GhostState::Intent));
    assert_eq!(ghosts.spec(0), Some(&ConstructionSpec::FluidNode));
    assert_eq!(ghosts.coords(1), Some(GlobalPosition::at_origin(3, 4)));
    assert_eq!(
        ghosts.wake_at_tick(0),
        Some(apply_tick + CONSTRUCTION_BUILD_TICKS),
        "wake_at_tick set from apply_tick at apply time"
    );
}

/// A `PlaceGhost` targeting a segment that is not live in the request's world is
/// a per-op failure (the op is skipped) while every other op in the batch still
/// applies — the best-effort per-op contract.
#[test]
fn apply_wire_ghost_batch_unknown_segment_is_per_op_failure() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    let bogus = SegmentId::new(99, 0);
    let ops = vec![
        place(ConstructionSpec::FluidNode, bogus, 1, 1), // op 0: unknown segment
        place(ConstructionSpec::FluidNode, segment, 2, 2), // op 1: valid
    ];
    let outcome = apply_wire_ghost_batch(&universe, &mut spatial, &(), world, ops, 5).unwrap();

    assert_eq!(outcome.operation_failures.len(), 1);
    assert_eq!(outcome.operation_failures[0].0, 0, "op 0 failed");
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("UnknownSegment"),
    );
    // Only the valid op placed — and it took slot 0 (the failed op allocated
    // nothing), so the surviving placement is op_index 1 → slot 0.
    let g0 = GhostId::from_segment(segment, 0);
    assert_eq!(outcome.id_mappings.placements, vec![(1, g0, 0)]);
    assert_eq!(spatial.construction().world_build_queue(world), &[g0]);
}

/// A whole-request abort when the target world is gone (here: never existed) —
/// no per-op failures, nothing placed.
#[test]
fn apply_wire_ghost_batch_world_missing_aborts() {
    let mut spatial = SpatialSim::new();
    let (universe, _world, segment) = build_universe_with_segment(&mut spatial);
    let ops = vec![place(ConstructionSpec::FluidNode, segment, 1, 1)];
    let err =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), WorldId(999), ops, 5).unwrap_err();
    assert_eq!(err, GhostWireApplyError::WorldMissing);
    // Nothing placed.
    assert!(
        spatial
            .construction()
            .world_build_queue(WorldId(999))
            .is_empty()
    );
    let arc = spatial.segment_spatial(segment).unwrap();
    assert_eq!(arc.lock().unwrap().ghosts().active_count(), 0);
}

/// Deterministic allocation: two independent peers (a server sim and a
/// client-mirror sim) applying the identical batch to identical state allocate
/// byte-identical `GhostId`s and converge on identical `state_hash` — the
/// lockstep contract `apply_wire_ghost_batch` exists to uphold.
#[test]
fn apply_wire_ghost_batch_deterministic_across_peers() {
    let mut server = SpatialSim::new();
    let (u_server, world, seg_s) = build_universe_with_segment(&mut server);
    let mut mirror = SpatialSim::new_client_mirror();
    let (u_mirror, _w, seg_m) = build_universe_with_segment(&mut mirror);
    assert_eq!(seg_s, seg_m, "both built the same segment id");
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "fresh peers start byte-identical"
    );

    let ops = vec![
        place(ConstructionSpec::FluidNode, seg_s, 1, 2),
        place(
            ConstructionSpec::Storage(factory_core::world::StorageSpec::new(
                64,
                factory_types::SlotLimitConfigId::NONE,
            )),
            seg_s,
            3,
            4,
        ),
    ];
    let out_s = apply_wire_ghost_batch(&u_server, &mut server, &(), world, ops.clone(), 7).unwrap();
    let out_m = apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, ops, 7).unwrap();

    assert_eq!(
        out_s.id_mappings.placements, out_m.id_mappings.placements,
        "both peers allocate identical GhostIds"
    );
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers converge byte-identical after the same client-origin placement"
    );
}

// =============================================================================
// ConfigureGhost — config-class whole-spec replace + config-lockout (GH #189 G3a)
// =============================================================================

fn configure(ghost: GhostId, generation: u16, spec: ConstructionSpec) -> GhostOp {
    GhostOp::ConfigureGhost {
        ghost: GhostIdRef::External {
            id: ghost,
            generation,
        },
        spec: Box::new(spec),
    }
}

/// Happy path: a `ConfigureGhost` against a placed `Intent` ghost replaces its
/// `specs` column wholesale, leaves coords / target / wake_at_tick / state
/// untouched, and records NO id_mapping (a configure allocates nothing).
#[test]
fn apply_wire_ghost_batch_configure_replaces_spec() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    let place_ops = vec![place(ConstructionSpec::FluidNode, segment, 1, 2)];
    apply_wire_ghost_batch(&universe, &mut spatial, &(), world, place_ops, 5).unwrap();
    let g0 = GhostId::from_segment(segment, 0);

    let new_spec = ConstructionSpec::PassiveFluidSource { rate: 42 };
    let cfg_ops = vec![configure(g0, 0, new_spec.clone())];
    let outcome = apply_wire_ghost_batch(&universe, &mut spatial, &(), world, cfg_ops, 6).unwrap();

    assert!(outcome.operation_failures.is_empty(), "configure succeeded");
    assert!(
        outcome.id_mappings.placements.is_empty(),
        "a configure allocates no ghost ⇒ no id_mapping"
    );
    let arc = spatial.segment_spatial(segment).unwrap();
    let guard = arc.lock().unwrap();
    let ghosts = guard.ghosts();
    assert_eq!(ghosts.spec(0), Some(&new_spec), "spec replaced wholesale");
    assert_eq!(
        ghosts.coords(0),
        Some(GlobalPosition::at_origin(1, 2)),
        "coords untouched"
    );
    assert_eq!(ghosts.state(0), Some(GhostState::Intent), "still Intent");
    assert_eq!(
        ghosts.wake_at_tick(0),
        Some(5 + CONSTRUCTION_BUILD_TICKS),
        "wake_at_tick untouched (the ghost does not re-time)"
    );
}

/// A `ConfigureGhost` whose `External` generation does not match the slot's
/// current ABA stamp (a stale ref to a reused slot) is a per-op `StaleGhostRef`
/// failure; the spec is NOT replaced.
#[test]
fn apply_wire_ghost_batch_configure_stale_generation_fails() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
        5,
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);

    // Claim generation 1 — the live slot is generation 0.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![configure(g0, 1, ConstructionSpec::FluidNode)],
        6,
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert_eq!(outcome.operation_failures[0].0, 0);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleGhostRef"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
}

/// A `ConfigureGhost` against a tombstoned / never-placed ghost is a per-op
/// `UnknownGhost` failure.
#[test]
fn apply_wire_ghost_batch_configure_unknown_ghost_fails() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    let phantom = GhostId::from_segment(segment, 7); // never placed
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![configure(phantom, 0, ConstructionSpec::FluidNode)],
        5,
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("UnknownGhost"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
}

/// The config-lockout: a `ConfigureGhost` against a ghost whose build has
/// started (`GhostState::Construction`, set via `mark_ghost_constructing`) is a
/// per-op `ConfigLocked` failure; the spec is NOT replaced. This is the
/// determinism-load-bearing G3 behavior (the ghost-tier #172/#174 analog).
#[test]
fn apply_wire_ghost_batch_configure_locked_on_construction() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
        5,
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    // Transition to Construction (the replicated build-start).
    assert!(spatial.mark_ghost_constructing(g0));

    let new_spec = ConstructionSpec::PassiveFluidSource { rate: 9 };
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![configure(g0, 0, new_spec)],
        6,
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("ConfigLocked"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
    // Spec unchanged (the lockout refused the replace).
    let arc = spatial.segment_spatial(segment).unwrap();
    assert_eq!(
        arc.lock().unwrap().ghosts().spec(0),
        Some(&ConstructionSpec::FluidNode),
        "locked-out configure left the original spec"
    );
}

/// Copy-paste shape: a single batch of two `ConfigureGhost` ops (External refs)
/// reconfigures two placed ghosts, and two independent peers applying the same
/// batch converge byte-identical — the lockstep contract for configures.
#[test]
fn apply_wire_ghost_batch_configure_copy_paste_deterministic_across_peers() {
    let mk = |spatial: &mut SpatialSim| {
        let (u, world, seg) = build_universe_with_segment(spatial);
        apply_wire_ghost_batch(
            &u,
            spatial,
            &(),
            world,
            vec![
                place(ConstructionSpec::FluidNode, seg, 1, 1),
                place(ConstructionSpec::FluidNode, seg, 2, 2),
            ],
            7,
        )
        .unwrap();
        (u, world, seg)
    };
    let mut server = SpatialSim::new();
    let (u_server, world, seg) = mk(&mut server);
    let mut mirror = SpatialSim::new_client_mirror();
    let (u_mirror, _w, _s) = mk(&mut mirror);
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers identical after the same placements"
    );

    let g0 = GhostId::from_segment(seg, 0);
    let g1 = GhostId::from_segment(seg, 1);
    let paste = vec![
        configure(g0, 0, ConstructionSpec::PassiveFluidSource { rate: 1 }),
        configure(g1, 0, ConstructionSpec::PassiveFluidSource { rate: 1 }),
    ];
    let os = apply_wire_ghost_batch(&u_server, &mut server, &(), world, paste.clone(), 9).unwrap();
    let om = apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, paste, 9).unwrap();
    assert!(os.operation_failures.is_empty() && om.operation_failures.is_empty());
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers converge byte-identical after the same copy-paste configure batch"
    );
}

// =============================================================================
// Cross-batch ghost refs — the spatial-tier resolver (GH #189 G3b)
// =============================================================================

const H1: ScheduledMutationHandle = ScheduledMutationHandle(1);

fn configure_pending(
    handle: ScheduledMutationHandle,
    op_index: u16,
    spec: ConstructionSpec,
) -> GhostOp {
    GhostOp::ConfigureGhost {
        ghost: GhostIdRef::PendingInScheduled { handle, op_index },
        spec: Box::new(spec),
    }
}

/// `resolve_ghost_cross_batch_refs` rewrites a `PendingInScheduled` ref to
/// `External` against the handle's applied placements, leaving `PlaceGhost`
/// (no ref) untouched and returning no failures.
#[test]
fn resolve_ghost_cross_batch_refs_rewrites_pending_to_external() {
    let seg = SegmentId::new(0, 0);
    let g = GhostId::from_segment(seg, 4);
    let mut lookup = std::collections::HashMap::new();
    lookup.insert(
        H1,
        GhostIdMappings {
            placements: vec![(0, g, 7)], // op_index 0 -> ghost g, generation 7
        },
    );
    let mut ops = vec![
        place(ConstructionSpec::FluidNode, seg, 1, 1),
        configure_pending(H1, 0, ConstructionSpec::FluidNode),
    ];
    let failures = resolve_ghost_cross_batch_refs(&mut ops, &lookup);
    assert!(failures.is_empty(), "the ref resolved");
    assert_eq!(
        ops[1],
        GhostOp::ConfigureGhost {
            ghost: GhostIdRef::External {
                id: g,
                generation: 7
            },
            spec: Box::new(ConstructionSpec::FluidNode),
        },
        "PendingInScheduled rewritten to External{{g, 7}}"
    );
}

/// An unresolvable ref (unknown handle, or `op_index` past the handle's
/// placements) is left unrewritten and reported as `UnresolvedHandle`.
#[test]
fn resolve_ghost_cross_batch_refs_unresolved_handle() {
    let seg = SegmentId::new(0, 0);
    // Empty lookup ⇒ H1 is unknown.
    let lookup: std::collections::HashMap<ScheduledMutationHandle, GhostIdMappings> =
        std::collections::HashMap::new();
    let mut ops = vec![configure_pending(H1, 0, ConstructionSpec::FluidNode)];
    let failures = resolve_ghost_cross_batch_refs(&mut ops, &lookup);
    assert_eq!(
        failures,
        vec![(
            0,
            GhostRefResolutionError::UnresolvedHandle {
                handle: H1,
                op_index: 0
            }
        )]
    );
    // op_index past the placements is also unresolved.
    let mut lookup2 = std::collections::HashMap::new();
    lookup2.insert(
        H1,
        GhostIdMappings {
            placements: vec![(0, GhostId::from_segment(seg, 0), 0)],
        },
    );
    let mut ops2 = vec![configure_pending(H1, 5, ConstructionSpec::FluidNode)];
    let failures2 = resolve_ghost_cross_batch_refs(&mut ops2, &lookup2);
    assert_eq!(failures2.len(), 1, "op_index 5 not in the placements");
}

/// `collect_ghost_referenced_handles` finds every `PendingInScheduled` handle
/// (for the resync reship), ignoring `External` + `PlaceGhost`.
#[test]
fn collect_ghost_referenced_handles_finds_pending() {
    let seg = SegmentId::new(0, 0);
    let ops = vec![
        place(ConstructionSpec::FluidNode, seg, 1, 1),
        configure_pending(H1, 0, ConstructionSpec::FluidNode),
        configure(
            GhostId::from_segment(seg, 0),
            0,
            ConstructionSpec::FluidNode,
        ), // External
    ];
    let mut out = Vec::new();
    collect_ghost_referenced_handles(&ops, &mut out);
    assert_eq!(out, vec![H1]);
}

/// End-to-end through `apply_wire_ghost_batch`: a `ConfigureGhost` carrying a
/// `PendingInScheduled` ref resolves against the lookup and applies (the spec is
/// replaced on the referenced ghost). Both peers run the same fn ⇒ lockstep.
#[test]
fn apply_wire_ghost_batch_configure_via_pending_in_scheduled() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    // Place a ghost (slot 0, gen 0) via a prior "batch"; stash its mappings
    // under H1 (what the server's AppliedGhost terminal / client mirror holds).
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
        5,
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    let mut lookup = std::collections::HashMap::new();
    lookup.insert(
        H1,
        GhostIdMappings {
            placements: vec![(0, g0, 0)],
        },
    );

    let new_spec = ConstructionSpec::PassiveFluidSource { rate: 11 };
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &lookup,
        world,
        vec![configure_pending(H1, 0, new_spec.clone())],
        6,
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "the pending ref resolved + the configure applied"
    );
    // The broadcast echo keeps the PRE-rewrite PendingInScheduled form (so every
    // recipient re-runs the resolver).
    assert_eq!(
        outcome.operations[0],
        configure_pending(H1, 0, new_spec.clone()),
        "echo is the pre-rewrite op"
    );
    let arc = spatial.segment_spatial(segment).unwrap();
    assert_eq!(
        arc.lock().unwrap().ghosts().spec(0),
        Some(&new_spec),
        "the resolved ghost's spec was replaced"
    );
}

/// An unresolvable `PendingInScheduled` at apply time is a per-op
/// `UnresolvedHandle` failure (the op is skipped), surfaced with
/// `is_dependency_failure = true`.
#[test]
fn apply_wire_ghost_batch_configure_unresolved_pending_fails() {
    let mut spatial = SpatialSim::new();
    let (universe, world, _segment) = build_universe_with_segment(&mut spatial);
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(), // empty store ⇒ H1 unresolved
        world,
        vec![configure_pending(H1, 0, ConstructionSpec::FluidNode)],
        6,
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert_eq!(outcome.operation_failures[0].0, 0);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("UnresolvedHandle"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
    assert!(
        outcome.operation_failures[0].1.is_dependency_failure,
        "a cross-batch resolution failure is a dependency failure"
    );
}

// =============================================================================
// CancelGhost — clean Intent teardown + Construction cancel-lockout (GH #189 G3c)
// =============================================================================

fn cancel(ghost: GhostId, generation: u16) -> GhostOp {
    GhostOp::CancelGhost {
        ghost: GhostIdRef::External {
            id: ghost,
            generation,
        },
    }
}

/// A `CancelGhost` against a placed `Intent` ghost drops its row + build-queue
/// entry (the clean teardown), and two peers applying the same cancel converge.
#[test]
fn apply_wire_ghost_batch_cancel_intent_clean() {
    let mk = |spatial: &mut SpatialSim| {
        let (u, world, seg) = build_universe_with_segment(spatial);
        apply_wire_ghost_batch(
            &u,
            spatial,
            &(),
            world,
            vec![place(ConstructionSpec::FluidNode, seg, 1, 2)],
            5,
        )
        .unwrap();
        (u, world, seg)
    };
    let mut server = SpatialSim::new();
    let (u_server, world, seg) = mk(&mut server);
    let mut mirror = SpatialSim::new_client_mirror();
    let (u_mirror, _w, _s) = mk(&mut mirror);
    let g0 = GhostId::from_segment(seg, 0);
    assert_eq!(server.construction().world_build_queue(world), &[g0]);
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers identical after the placement"
    );

    let os =
        apply_wire_ghost_batch(&u_server, &mut server, &(), world, vec![cancel(g0, 0)], 6).unwrap();
    let om =
        apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, vec![cancel(g0, 0)], 6).unwrap();
    assert!(os.operation_failures.is_empty() && om.operation_failures.is_empty());
    assert!(
        server.construction().world_build_queue(world).is_empty(),
        "build-queue entry dropped on cancel"
    );
    let arc = server.segment_spatial(seg).unwrap();
    assert_eq!(
        arc.lock().unwrap().ghosts().active_count(),
        0,
        "the ghost row is torn down"
    );
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers converge byte-identical after the same cancel"
    );
}

/// The cancel-lockout: a `CancelGhost` against a build-started `Construction`
/// ghost is a per-op `CancelLocked` failure; the ghost survives (the in-flight
/// born-config-`Add` disposition is GH #189 G5).
#[test]
fn apply_wire_ghost_batch_cancel_locked_on_construction() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
        5,
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    assert!(spatial.mark_ghost_constructing(g0));

    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, vec![cancel(g0, 0)], 6)
            .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("CancelLocked"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
    assert!(
        spatial
            .segment_spatial(segment)
            .unwrap()
            .lock()
            .unwrap()
            .ghosts()
            .is_active_slot(0),
        "the locked-out cancel left the ghost row live"
    );
}

/// A `CancelGhost` with a stale `External` generation fails `StaleGhostRef`.
#[test]
fn apply_wire_ghost_batch_cancel_stale_generation_fails() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
        5,
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, vec![cancel(g0, 9)], 6)
            .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StaleGhostRef"),
        "got: {}",
        outcome.operation_failures[0].1.reason
    );
}

/// A `CancelGhost` carrying a `PendingInScheduled` ref is rejected
/// `CancelTargetsPending` by the resolver (removal targets a real ghost only) —
/// even with a populated lookup that WOULD resolve it for a configure.
#[test]
fn apply_wire_ghost_batch_cancel_pending_rejected() {
    let seg = SegmentId::new(0, 0);
    let mut lookup = std::collections::HashMap::new();
    lookup.insert(
        H1,
        GhostIdMappings {
            placements: vec![(0, GhostId::from_segment(seg, 0), 0)],
        },
    );
    let mut ops = vec![GhostOp::CancelGhost {
        ghost: GhostIdRef::PendingInScheduled {
            handle: H1,
            op_index: 0,
        },
    }];
    let failures = resolve_ghost_cross_batch_refs(&mut ops, &lookup);
    assert_eq!(
        failures,
        vec![(
            0,
            GhostRefResolutionError::CancelTargetsPending { op_index: 0 }
        )],
        "a PendingInScheduled cancel is rejected, not resolved"
    );
    // The ref is left unrewritten (still PendingInScheduled).
    assert!(matches!(
        ops[0],
        GhostOp::CancelGhost {
            ghost: GhostIdRef::PendingInScheduled { .. }
        }
    ));
}

// =============================================================================
// G4a-i — capacity-limited construction-flight storage + the capacity config op
// =============================================================================

/// `available()` is `total − in_flight`, saturating (lowering `total` below
/// `in_flight` yields 0, never underflows).
#[test]
fn construction_drone_pool_available_is_total_minus_in_flight() {
    assert_eq!(ConstructionDronePool::default().available(), 0);
    assert_eq!(
        ConstructionDronePool {
            total: 5,
            in_flight: 2
        }
        .available(),
        3
    );
    assert_eq!(
        ConstructionDronePool {
            total: 2,
            in_flight: 5
        }
        .available(),
        0,
        "saturating: total below in_flight clamps to 0, no underflow"
    );
}

/// The dedicated construction-flight SoA's read-only surface (G4a-i — `push`/
/// the arrival-advance land in G4a-ii): a freshly-`new()` array is empty.
#[test]
fn construction_flight_arrays_empty_surface() {
    let flights = ConstructionFlightArrays::new();
    assert!(flights.is_empty());
    assert_eq!(flights.capacity(), 0);
    assert_eq!(flights.active_count(), 0);
    assert_eq!(flights, ConstructionFlightArrays::default());
}

/// `GhostOp::SetConstructionCapacity` applies as a config-class op: it sets the
/// world's `ConstructionDronePool.total` (creating the pool entry), allocates no
/// id_mapping, and carries no per-op failure. A second set overwrites `total`.
#[test]
fn apply_wire_ghost_batch_set_construction_capacity() {
    let mut spatial = SpatialSim::new();
    let (universe, world, _segment) = build_universe_with_segment(&mut spatial);
    assert_eq!(
        spatial.construction().world_drone_pool(world),
        None,
        "no pool until capacity is set"
    );

    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::SetConstructionCapacity { count: 4 }],
        7,
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert!(
        outcome.id_mappings.placements.is_empty(),
        "a capacity config allocates no ghost id"
    );
    assert_eq!(
        spatial.construction().world_drone_pool(world),
        Some(ConstructionDronePool {
            total: 4,
            in_flight: 0
        }),
    );

    // A re-set overwrites `total` (in_flight stays 0 — nothing dispatched yet).
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::SetConstructionCapacity { count: 1 }],
        9,
    )
    .unwrap();
    assert_eq!(
        spatial
            .construction()
            .world_drone_pool(world)
            .unwrap()
            .total,
        1,
    );
}

/// Determinism: a server and a client-mirror applying the identical
/// `SetConstructionCapacity` op land byte-identical per-world spatial hashes
/// (the pool rides the per-world checksum).
#[test]
fn set_construction_capacity_converges_across_peers() {
    let mut server = SpatialSim::new();
    let (su, world, _seg) = build_universe_with_segment(&mut server);
    let mut client = SpatialSim::new_client_mirror();
    let (cu, _w, _s) = build_universe_with_segment(&mut client);

    let op = || vec![GhostOp::SetConstructionCapacity { count: 3 }];
    apply_wire_ghost_batch(&su, &mut server, &(), world, op(), 4).unwrap();
    apply_wire_ghost_batch(&cu, &mut client, &(), world, op(), 4).unwrap();

    assert_eq!(
        server.world_state_hash(&su, world),
        client.world_state_hash(&cu, world),
        "the replicated pool converges in the per-world spatial checksum",
    );
}
