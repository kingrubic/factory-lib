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
use factory_drone::{
    CONSTRUCTION_BUILD_TICKS, ConstructionEvent, GhostArrays, GhostId, SpatialSim,
};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{SegmentId, WorldId};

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
