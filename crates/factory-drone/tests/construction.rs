//! Construction-request (ghost) subsystem behavior tests.
//!
//! Covers the `SpatialSim` half of the MVP vertical slice (the server
//! bridge + wire path live in `factory-server`; the 2-client lockstep
//! parity bar is `factory-server`'s `construction_wire` suite):
//!
//! - [`GhostArrays`] SoA allocation: free-list reuse + per-slot generation.
//! - The server-side construction decider: placement → `GhostPlaced`,
//!   depot-dispatched flight → born-config commit-request at arrival (fired
//!   exactly once), teardown via `remove_ghost`.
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
    ConstructionArrival, ConstructionDepot, ConstructionDronePool, ConstructionEvent,
    ConstructionFlightArrays, ConstructionFlightRenderStatus, ConstructionFlightState,
    ConstructionSubsystem, GhostArrays, GhostId, GhostSpec, GhostState, SpatialSim,
    TransportCostConfig,
};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    FlightId, PowerBufferGeneration, PowerBufferId, ScheduledMutationHandle, SegmentId,
    SlotBankGeneration, SlotBankId, Ticks, WorldId,
};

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

/// The legacy fixed one-way construction travel time the pre-depot tests
/// were written against; reproduced via a zero-energy static-ticks
/// transport config so their timing assertions carry over.
const TEST_TRAVEL_TICKS: Ticks = 10;

/// Places a zero-cost test depot in `world` anchored at `segment`: a
/// fixed `TEST_TRAVEL_TICKS` travel time (no distance term) and zero trip
/// energy, so no power buffer is needed (the gate passes at charge 0) and
/// the legacy `CONSTRUCTION_BUILD_TICKS = 10` timing is preserved.
fn place_test_depot(spatial: &mut SpatialSim, world: WorldId, segment: SegmentId, capacity: u16) {
    spatial.set_construction_transport_cost(
        world,
        TransportCostConfig {
            local_static_energy: 0,
            local_energy_per_distance: 0,
            local_static_ticks: TEST_TRAVEL_TICKS,
            local_distance_per_tick: 0,
            global_static_energy: 0,
            global_energy_per_distance: 0,
            global_static_ticks: TEST_TRAVEL_TICKS,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        },
    );
    assert!(spatial.place_construction_depot(
        world,
        ConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            pool: ConstructionDronePool {
                total: capacity,
                in_flight: 0
            },
            power_buffer: PowerBufferId::NONE,
            power_buffer_generation: PowerBufferGeneration::ZERO,
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
        },
    ));
}

#[test]
fn ghost_arrays_push_remove_freelist() {
    let mut g = GhostArrays::new();
    assert!(g.is_empty());

    let seg = SegmentId::new(2, 0);
    let s0 = g.push(
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(1, 2),
        seg,
    );
    let s1 = g.push(
        ConstructionSpec::PassiveFluidSource { rate: 5 }.into(),
        GlobalPosition::at_origin(3, 4),
        seg,
    );
    assert_eq!(s0, 0);
    assert_eq!(s1, 1);
    assert_eq!(g.active_count(), 2);
    assert_eq!(g.capacity(), 2);

    // Row getters.
    assert_eq!(g.coords(s0), Some(GlobalPosition::at_origin(1, 2)));
    assert_eq!(g.target_segment(s1), Some(seg));
    assert_eq!(
        g.spec(s0).map(|s| &s.target),
        Some(&ConstructionSpec::FluidNode)
    );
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
        ConstructionSpec::PassiveFluidSource { rate: 9 }.into(),
        GlobalPosition::at_origin(7, 8),
        seg,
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

/// The full dispatch → arrive → return flight lifecycle on the server
/// decider: with a 1-drone pool a placed ghost dispatches the same tick
/// (`Intent → Construction { flight }`, `in_flight++`, `GhostDispatched`), the
/// flight flips `Outbound → Returning` + emits its born-config commit-request
/// exactly once at `arrival_tick`, and the pool frees (`in_flight--`, slot gone)
/// at `return_tick`.
#[test]
fn decider_dispatches_flight_arrives_and_returns() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);

    // Seed a 1-drone construction depot, then request a placement.
    place_test_depot(&mut spatial, world, segment_id, 1);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    let dispatch_tick = universe.current_tick();
    // Tick: the decider drains the placement (GhostPlaced), then dispatches it
    // the same tick (a free drone is available) — GhostDispatched.
    spatial.tick(&mut universe);

    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.placements.len(), 1, "one GhostPlaced this tick");
    assert_eq!(outs.dispatches.len(), 1, "dispatched the same tick");
    assert!(outs.commits.is_empty(), "not arrived yet");
    let ghost_id = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced { ghost_id, .. } => *ghost_id,
        other => panic!("expected GhostPlaced, got {other:?}"),
    };
    let (flight, arrival_tick, return_tick) = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id: g,
            world: w,
            flight,
            origin,
            reserved_energy,
            dispatch_tick: d,
            arrival_tick,
            return_tick,
            material_correlations,
        } => {
            assert_eq!(*g, ghost_id);
            assert_eq!(*w, world);
            assert_eq!(*d, dispatch_tick);
            assert!(
                material_correlations.is_empty(),
                "a bill-less legacy ghost carries no pickup correlations"
            );
            assert_eq!(
                *origin,
                GlobalPosition::at_origin(0, 0),
                "the flight originates at the depot"
            );
            assert_eq!(*reserved_energy, 0, "the zero-cost test config trips free");
            assert_eq!(*arrival_tick, dispatch_tick + TEST_TRAVEL_TICKS);
            assert_eq!(*return_tick, *arrival_tick + TEST_TRAVEL_TICKS);
            (*flight, *arrival_tick, *return_tick)
        }
        other => panic!("expected GhostDispatched, got {other:?}"),
    };

    // The ghost is now Construction { flight }, off the queue; the pool shows one
    // drone in flight; the flight is Outbound.
    assert!(
        spatial.construction().world_build_queue(world).is_empty(),
        "dispatched ghost left the build queue"
    );
    assert_eq!(
        spatial
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        1
    );
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .active_count(),
        1
    );
    {
        let arc = spatial.segment_spatial(segment_id).unwrap();
        assert_eq!(
            arc.lock().unwrap().ghosts().state(ghost_id.sequence),
            Some(GhostState::Construction { flight })
        );
    }

    // Tick to the arrival tick: the flight flips Outbound → Returning and emits
    // its commit-request exactly once.
    let mut commits = 0usize;
    while universe.current_tick() <= return_tick {
        let at = universe.current_tick();
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        for commit in outs.commits {
            commits += 1;
            assert_eq!(commit.ghost_id, ghost_id);
            assert_eq!(commit.target_segment, segment_id);
            assert_eq!(
                at, arrival_tick,
                "commit fires in the pre_core at current == arrival_tick"
            );
        }
    }
    assert_eq!(
        commits, 1,
        "born-config commit emitted exactly once (at arrival)"
    );

    // After the return tick the pool is free again and the flight slot is gone.
    assert_eq!(
        spatial
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        0,
        "drone returned to the pool at return_tick"
    );
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .active_count(),
        0,
        "flight completed + freed its slot"
    );

    // Teardown (what the bridge / client handle-match runs on Add apply): the row
    // is gone. (The ghost stays Construction until then; here it already built.)
    assert!(spatial.remove_ghost(&universe, ghost_id));
    let arc = spatial.segment_spatial(segment_id).unwrap();
    assert_eq!(arc.lock().unwrap().ghosts().active_count(), 0);
}

/// With an empty pool (a depot with zero capacity) a placed ghost is **not**
/// dispatched — it stays `Intent` in the build queue, no flight is created.
/// (The zero-capacity depot pool is `{total: 0, in_flight: 0}`, so
/// `available() == 0`.)
#[test]
fn decider_does_not_dispatch_without_capacity() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);
    place_test_depot(&mut spatial, world, segment_id, 0);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    let ghost_id = GhostId::from_segment(segment_id, 0);
    // Tick repeatedly: with no drones the ghost never dispatches.
    for _ in 0..(TEST_TRAVEL_TICKS + 5) {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        assert!(outs.dispatches.is_empty(), "no dispatch without capacity");
        assert!(outs.commits.is_empty(), "no build without dispatch");
    }
    assert_eq!(
        spatial.construction().world_build_queue(world),
        &[ghost_id],
        "ghost still queued, awaiting a drone"
    );
    let arc = spatial.segment_spatial(segment_id).unwrap();
    assert_eq!(
        arc.lock().unwrap().ghosts().state(ghost_id.sequence),
        Some(GhostState::Intent),
        "ghost stays Intent — never dispatched"
    );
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
        ConstructionSpec::PassiveFluidSource { rate: 7 }.into(),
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
        } => (
            *ghost_id,
            *world,
            spec.as_ref().clone(),
            *coords,
            *target_segment,
        ),
        other => panic!("expected GhostPlaced, got {other:?}"),
    };

    // Mirror advances the same tick (no drones ⇒ a no-op scheduler), then
    // replays the broadcast placement.
    mirror.tick(&mut u_mirror);
    let (ghost_id, w, spec, coords, target) = placed;
    mirror.mirror_apply_ghost_placed(ghost_id, w, spec, coords, target);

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
// apply_wire_ghost_batch — the shared apply pipeline
// =============================================================================

fn place(spec: impl Into<GhostSpec>, segment: SegmentId, x: i32, y: i32) -> GhostOp {
    GhostOp::PlaceGhost {
        spec: Box::new(spec.into()),
        segment,
        coords: GlobalPosition::at_origin(x, y),
    }
}

/// Happy path: a 2-op `PlaceGhost` batch allocates two sequential ghosts on the
/// segment (each `Intent`, awaiting a drone), enqueues both into the world build
/// queue (ascending `GhostId` order), and returns the allocated
/// `(op_index, ghost_id, generation)` id_mappings in op order.
#[test]
fn apply_wire_ghost_batch_places_and_enqueues() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    let ops = vec![
        place(ConstructionSpec::FluidNode, segment, 1, 2),
        place(
            ConstructionSpec::PassiveFluidSource { rate: 3 },
            segment,
            3,
            4,
        ),
    ];
    let outcome = apply_wire_ghost_batch(&universe, &mut spatial, &(), world, ops).unwrap();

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
    assert_eq!(
        ghosts.spec(0).map(|s| &s.target),
        Some(&ConstructionSpec::FluidNode)
    );
    assert_eq!(ghosts.coords(1), Some(GlobalPosition::at_origin(3, 4)));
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
    let outcome = apply_wire_ghost_batch(&universe, &mut spatial, &(), world, ops).unwrap();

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
    let err = apply_wire_ghost_batch(&universe, &mut spatial, &(), WorldId(999), ops).unwrap_err();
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
    let out_s = apply_wire_ghost_batch(&u_server, &mut server, &(), world, ops.clone()).unwrap();
    let out_m = apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, ops).unwrap();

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
// ConfigureGhost — config-class whole-spec replace + config-lockout
// =============================================================================

fn configure(ghost: GhostId, generation: u16, spec: impl Into<GhostSpec>) -> GhostOp {
    GhostOp::ConfigureGhost {
        ghost: GhostIdRef::External {
            id: ghost,
            generation,
        },
        spec: Box::new(spec.into()),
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
    apply_wire_ghost_batch(&universe, &mut spatial, &(), world, place_ops).unwrap();
    let g0 = GhostId::from_segment(segment, 0);

    let new_spec: GhostSpec = ConstructionSpec::PassiveFluidSource { rate: 42 }.into();
    let cfg_ops = vec![configure(g0, 0, new_spec.clone())];
    let outcome = apply_wire_ghost_batch(&universe, &mut spatial, &(), world, cfg_ops).unwrap();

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

/// The config-lockout (relaxed for G4b): a `ConfigureGhost` against a
/// `Construction` ghost is allowed *while the flight is `Outbound`* (covered by
/// [`apply_wire_ghost_batch_configure_while_outbound_rewrites_spec`]) but locks
/// out once the flight **arrives** (flips `Returning` — the born-config `Add` is
/// committed). This pins the locked half: the flight is flown past `arrival_tick`
/// (Returning, slot still live — distinct from the freed-slot case) and the
/// configure is a per-op `ConfigLocked` failure that leaves the spec untouched.
#[test]
fn apply_wire_ghost_batch_configure_locked_once_flight_returning() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    // Dispatch g0 to Construction (seed a depot + tick), then fly it past arrival
    // so its flight is Returning (the born-config Add committed at arrival). The
    // flight is not yet at return, so its slot is still live.
    place_test_depot(&mut spatial, world, segment, 1);
    spatial.tick(&mut universe);
    while universe.current_tick() <= TEST_TRAVEL_TICKS + 1 {
        spatial.tick(&mut universe);
    }
    let flight = match spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .state(0)
    {
        Some(GhostState::Construction { flight }) => flight,
        other => panic!("expected Construction, got {other:?}"),
    };
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .state(flight),
        Some(ConstructionFlightState::Returning),
        "flight has arrived (Returning) but not yet returned",
    );

    let new_spec: GhostSpec = ConstructionSpec::PassiveFluidSource { rate: 9 }.into();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![configure(g0, 0, new_spec)],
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
        arc.lock().unwrap().ghosts().spec(0).map(|s| &s.target),
        Some(&ConstructionSpec::FluidNode),
        "locked-out configure left the original spec"
    );
}

/// G4b configure-while-Outbound: a `ConfigureGhost` against a `Construction`
/// ghost whose drone is still `Outbound` succeeds — it rewrites the `specs`
/// column the arrival commit reads (the spec lives on the ghost, not the flight),
/// while leaving the flight + pool untouched. The drone then builds the **new**
/// spec on arrival (the commit-request carries it).
#[test]
fn apply_wire_ghost_batch_configure_while_outbound_rewrites_spec() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    // Dispatch g0; the flight is Outbound (arrival is TEST_TRAVEL_TICKS away).
    place_test_depot(&mut spatial, world, segment, 1);
    spatial.tick(&mut universe);
    let flight = match spatial
        .segment_spatial(segment)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .state(0)
    {
        Some(GhostState::Construction { flight }) => flight,
        other => panic!("expected Construction, got {other:?}"),
    };
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .state(flight),
        Some(ConstructionFlightState::Outbound),
        "flight is en route",
    );
    let pool_before = spatial.construction().world_depot(world).unwrap().pool;

    let new_spec: GhostSpec = ConstructionSpec::PassiveFluidSource { rate: 9 }.into();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![configure(g0, 0, new_spec.clone())],
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "configure-while-Outbound is allowed: {:?}",
        outcome.operation_failures
    );
    // Spec replaced; flight + pool untouched (a configure touches only the spec).
    assert_eq!(
        spatial
            .segment_spatial(segment)
            .unwrap()
            .lock()
            .unwrap()
            .ghosts()
            .spec(0),
        Some(&new_spec),
        "configure rewrote the born-config spec",
    );
    assert_eq!(
        spatial.construction().world_depot(world).unwrap().pool,
        pool_before,
        "configure left the pool untouched",
    );
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .state(flight),
        Some(ConstructionFlightState::Outbound),
        "configure left the flight untouched",
    );

    // Fly to arrival: the born-config commit-request carries the NEW spec.
    let mut built_spec = None;
    while universe.current_tick() <= TEST_TRAVEL_TICKS + 1 {
        spatial.tick(&mut universe);
        for commit in spatial.take_construction_outputs().commits {
            if commit.ghost_id == g0 {
                built_spec = Some(commit.spec);
            }
        }
    }
    assert_eq!(
        built_spec,
        Some(new_spec.target),
        "the drone built the reconfigured spec on arrival",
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
    let os = apply_wire_ghost_batch(&u_server, &mut server, &(), world, paste.clone()).unwrap();
    let om = apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, paste).unwrap();
    assert!(os.operation_failures.is_empty() && om.operation_failures.is_empty());
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers converge byte-identical after the same copy-paste configure batch"
    );
}

// =============================================================================
// Cross-batch ghost refs — the spatial-tier resolver
// =============================================================================

const H1: ScheduledMutationHandle = ScheduledMutationHandle(1);

fn configure_pending(
    handle: ScheduledMutationHandle,
    op_index: u16,
    spec: impl Into<GhostSpec>,
) -> GhostOp {
    GhostOp::ConfigureGhost {
        ghost: GhostIdRef::PendingInScheduled { handle, op_index },
        spec: Box::new(spec.into()),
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
            spec: Box::new(ConstructionSpec::FluidNode.into()),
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

    let new_spec: GhostSpec = ConstructionSpec::PassiveFluidSource { rate: 11 }.into();
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &lookup,
        world,
        vec![configure_pending(H1, 0, new_spec.clone())],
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
// CancelGhost — clean Intent teardown + Construction cancel-lockout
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
        apply_wire_ghost_batch(&u_server, &mut server, &(), world, vec![cancel(g0, 0)]).unwrap();
    let om =
        apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, vec![cancel(g0, 0)]).unwrap();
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

/// The cancel-lockout: a `CancelGhost` against a
/// `Construction` ghost is allowed *while the flight is `Outbound`* (the recall —
/// covered by [`apply_wire_ghost_batch_cancel_while_outbound_recalls`]) but locks
/// out once the flight **arrives** (flips `Returning` — the born-config `Add` is
/// committed; the in-flight-`Add` disposition is the `Building`-state cancel
/// path). This pins the
/// locked half: the flight is flown past `arrival_tick` and the cancel is a
/// per-op `CancelLocked` failure that leaves the ghost row live.
#[test]
fn apply_wire_ghost_batch_cancel_locked_once_flight_returning() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    // Dispatch g0, then fly past arrival so its flight is Returning.
    place_test_depot(&mut spatial, world, segment, 1);
    spatial.tick(&mut universe);
    while universe.current_tick() <= TEST_TRAVEL_TICKS + 1 {
        spatial.tick(&mut universe);
    }

    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, vec![cancel(g0, 0)]).unwrap();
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

/// G4b cancel-while-Outbound = recall: a `CancelGhost` against a `Construction`
/// ghost whose drone is still `Outbound` succeeds and **recalls** the drone —
/// the flight turns around (`Returning`, retracing the distance it covered)
/// and the ghost row + build-queue entry are torn down — with no entity ever
/// built. The pool slot frees at the drone's **landing**
/// (`return = now + (now − dispatch)`), not at the cancel. Server + mirror
/// applying the same cancel converge byte-identical.
#[test]
fn apply_wire_ghost_batch_cancel_while_outbound_recalls() {
    // Drive a server to a dispatched-Outbound ghost, then replay the identical
    // GhostDispatched onto a mirror, so both peers hold the same Construction
    // state before the cancel.
    let mut server = SpatialSim::new();
    let (mut u_server, world, segment) = build_universe_with_segment(&mut server);
    apply_wire_ghost_batch(
        &u_server,
        &mut server,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    place_test_depot(&mut server, world, segment, 1);
    server.tick(&mut u_server);
    let outs = server.take_construction_outputs();
    assert_eq!(outs.dispatches.len(), 1, "server dispatched the ghost");
    let (flight, dispatch_tick) = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            flight,
            dispatch_tick,
            ..
        } => (*flight, *dispatch_tick),
        other => panic!("expected GhostDispatched, got {other:?}"),
    };

    // Mirror: identical universe + the identical (replicated) depot, replay the
    // broadcast dispatch.
    let mut mirror = SpatialSim::new_client_mirror();
    let (mut u_mirror, _w, _s) = build_universe_with_segment(&mut mirror);
    apply_wire_ghost_batch(
        &u_mirror,
        &mut mirror,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    place_test_depot(&mut mirror, world, segment, 1);
    mirror.tick(&mut u_mirror);
    for ev in &outs.dispatches {
        if let ConstructionEvent::GhostDispatched {
            ghost_id,
            world,
            flight,
            reserved_energy,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ..
        } = ev
        {
            mirror.mirror_apply_ghost_dispatched(
                *ghost_id,
                *world,
                *flight,
                *reserved_energy,
                *dispatch_tick,
                *arrival_tick,
                *return_tick,
            );
        }
    }
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers identical with the ghost dispatched (Outbound)"
    );

    let g0 = GhostId::from_segment(segment, 0);
    assert_eq!(
        server
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        1,
        "one drone out before the recall"
    );

    let os =
        apply_wire_ghost_batch(&u_server, &mut server, &(), world, vec![cancel(g0, 0)]).unwrap();
    let om =
        apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, vec![cancel(g0, 0)]).unwrap();
    assert!(
        os.operation_failures.is_empty() && om.operation_failures.is_empty(),
        "cancel-while-Outbound is allowed (recall)"
    );
    // The ghost row + queue entry drop at the cancel; the drone turns around
    // (Returning) and keeps its pool slot until it lands.
    let cancel_tick = u_server.current_tick();
    let expected_return = cancel_tick + (cancel_tick - dispatch_tick);
    assert_eq!(
        server
            .construction()
            .world_construction_flights(world)
            .state(flight),
        Some(ConstructionFlightState::Returning),
        "recall turned the drone around (turn-around, not an instant free)"
    );
    assert_eq!(
        server
            .construction()
            .world_construction_flights(world)
            .return_tick(flight),
        Some(expected_return),
        "the recalled drone retraces the distance it covered"
    );
    assert_eq!(
        server
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        1,
        "the pool slot stays claimed until the drone lands"
    );
    assert_eq!(
        server
            .segment_spatial(segment)
            .unwrap()
            .lock()
            .unwrap()
            .ghosts()
            .active_count(),
        0,
        "recall tore down the ghost row"
    );
    assert!(
        server.construction().world_build_queue(world).is_empty(),
        "no build-queue residue"
    );
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers converge byte-identical after the same recall"
    );

    // Fly home: the pool frees only at the computed return tick (the advance
    // at pre-increment current == expected_return completes the flight).
    while u_server.current_tick() <= expected_return {
        let before = u_server.current_tick();
        server.tick(&mut u_server);
        mirror.tick(&mut u_mirror);
        let landed = before == expected_return;
        assert_eq!(
            server
                .construction()
                .world_depot(world)
                .unwrap()
                .pool
                .in_flight,
            if landed { 0 } else { 1 },
            "the pool frees exactly at the turn-around return tick"
        );
        assert_eq!(
            server.state_hash(&u_server),
            mirror.state_hash(&u_mirror),
            "peers converge while the recalled drone flies home"
        );
    }
    assert_eq!(
        server
            .construction()
            .world_construction_flights(world)
            .active_count(),
        0,
        "landing freed the flight slot"
    );
}

/// The slot-reuse ABA defense: a ghost whose drone has
/// **returned** keeps a stale `Construction { flight }` (the bare oracle never
/// tears it down), and a later dispatch reuses that freed flight slot for a
/// *different* ghost. A cancel of the stale ghost must lock out — the
/// `ghost_ids[flight] == ghost` back-reference fails (the slot now builds the
/// other ghost), which is the correct answer (the stale ghost's build already
/// committed).
#[test]
fn apply_wire_ghost_batch_cancel_outbound_aba_reused_slot_locked() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    // Two ghosts, one drone: g0 flies first, g1 waits; when g0's drone returns,
    // g1 dispatches and reuses g0's freed flight slot.
    apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![
            place(ConstructionSpec::FluidNode, segment, 1, 1),
            place(ConstructionSpec::FluidNode, segment, 2, 2),
        ],
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    let g1 = GhostId::from_segment(segment, 1);
    place_test_depot(&mut spatial, world, segment, 1);
    // Tick until g0 has returned (arrival + return = 2 * TEST_TRAVEL_TICKS)
    // and g1 has dispatched into the reused slot.
    while universe.current_tick() <= 2 * TEST_TRAVEL_TICKS {
        spatial.tick(&mut universe);
    }
    let arc = spatial.segment_spatial(segment).unwrap();
    let (s0, s1) = {
        let guard = arc.lock().unwrap();
        (guard.ghosts().state(0), guard.ghosts().state(1))
    };
    // Both rows are Construction aliasing the same (reused) flight slot.
    let flight0 = match s0 {
        Some(GhostState::Construction { flight }) => flight,
        other => panic!("g0 expected stale Construction, got {other:?}"),
    };
    let flight1 = match s1 {
        Some(GhostState::Construction { flight }) => flight,
        other => panic!("g1 expected Construction, got {other:?}"),
    };
    assert_eq!(
        flight0, flight1,
        "g1's dispatch reused g0's freed flight slot"
    );
    // The live flight builds g1 (the back-ref), so a cancel of g0 locks out.
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .ghost_id(flight0),
        Some(g1),
        "the reused flight slot's back-ref names g1, not the stale g0"
    );

    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, vec![cancel(g0, 0)]).unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("CancelLocked"),
        "stale ghost over a reused slot locks out; got: {}",
        outcome.operation_failures[0].1.reason
    );
    // g1's live flight is untouched by the locked-out g0 cancel.
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .ghost_id(flight0),
        Some(g1),
        "g1's flight survived the locked g0 cancel"
    );
}

/// Drives a server to a dispatched-`Outbound` ghost and brings a client mirror to
/// the byte-identical state (placing the identical replicated depot + replaying
/// the broadcast `GhostDispatched`).
/// Returns both peers in lockstep at `current_tick == 1`, plus the ghost id + its
/// flight's `arrival_tick`. Each subsequent `tick` flips/returns the flight
/// identically on both (the advance is ungated / both-peers), so the cancel/arrival
/// boundary can be exercised symmetrically.
fn dispatch_ghost_server_and_mirror() -> (
    SpatialSim,
    Universe,
    SpatialSim,
    Universe,
    WorldId,
    GhostId,
    u32,
) {
    let mut server = SpatialSim::new();
    let (mut u_server, world, segment) = build_universe_with_segment(&mut server);
    apply_wire_ghost_batch(
        &u_server,
        &mut server,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    place_test_depot(&mut server, world, segment, 1);
    server.tick(&mut u_server);
    let outs = server.take_construction_outputs();
    let (ghost, arrival) = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id,
            arrival_tick,
            ..
        } => (*ghost_id, *arrival_tick),
        other => panic!("expected GhostDispatched, got {other:?}"),
    };

    let mut mirror = SpatialSim::new_client_mirror();
    let (mut u_mirror, _w, _s) = build_universe_with_segment(&mut mirror);
    apply_wire_ghost_batch(
        &u_mirror,
        &mut mirror,
        &(),
        world,
        vec![place(ConstructionSpec::FluidNode, segment, 1, 2)],
    )
    .unwrap();
    place_test_depot(&mut mirror, world, segment, 1);
    mirror.tick(&mut u_mirror); // decider gated off on the mirror — no dispatch here
    for ev in &outs.dispatches {
        if let ConstructionEvent::GhostDispatched {
            ghost_id,
            world,
            flight,
            reserved_energy,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ..
        } = ev
        {
            mirror.mirror_apply_ghost_dispatched(
                *ghost_id,
                *world,
                *flight,
                *reserved_energy,
                *dispatch_tick,
                *arrival_tick,
                *return_tick,
            );
        }
    }
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "server + mirror identical with the ghost dispatched (Outbound)"
    );
    (server, u_server, mirror, u_mirror, world, ghost, arrival)
}

/// The cancel/arrival tick boundary, clean half: a cancel whose apply lands at
/// `apply_at_tick == arrival_tick + 1` — i.e. applied (pre-tick step 1) at
/// `current == arrival_tick`, where the flight is *still* `Outbound` because the
/// step-2 advance has not yet run — **recalls** the drone and thereby
/// **suppresses** the step-2 born-config commit (no entity is ever built). The
/// verdict is identical on server + mirror (`state_hash` converges every tick).
#[test]
fn cancel_at_arrival_plus_one_recalls_and_suppresses_commit_both_peers() {
    let (mut server, mut u_server, mut mirror, mut u_mirror, world, ghost, arrival) =
        dispatch_ghost_server_and_mirror();
    // Advance both peers to the start of the arrival tick (the flight is still
    // Outbound — this tick's advance has not run yet).
    while u_server.current_tick() < arrival {
        server.tick(&mut u_server);
        mirror.tick(&mut u_mirror);
        assert!(
            server.take_construction_outputs().commits.is_empty(),
            "no commit before arrival"
        );
        assert_eq!(
            server.state_hash(&u_server),
            mirror.state_hash(&u_mirror),
            "peers lockstep pre-arrival"
        );
    }
    assert_eq!(u_server.current_tick(), arrival);

    // Cancel on BOTH peers at current == arrival (apply_at_tick == arrival + 1):
    // the flight is Outbound ⇒ recall, beating the step-2 commit.
    let cs =
        apply_wire_ghost_batch(&u_server, &mut server, &(), world, vec![cancel(ghost, 0)]).unwrap();
    let cm =
        apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, vec![cancel(ghost, 0)]).unwrap();
    assert!(
        cs.operation_failures.is_empty() && cm.operation_failures.is_empty(),
        "the Outbound cancel recalls at the boundary"
    );
    // The recall is a turn-around: the drone flips Returning at the cancel
    // (retracing its covered distance — dispatched at 0, so it lands at
    // 2 * arrival) and keeps its pool slot until landing.
    let expected_return = arrival + arrival;
    assert_eq!(
        server
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        1,
        "the recalled drone still holds its pool slot"
    );

    // Run the arrival tick + a margin past the turn-around landing: the flight
    // was already flipped Returning by the recall, so the advance never sees an
    // Outbound arrival ⇒ NO born-config commit is ever emitted, and the drone
    // lands (pool + slot free) at the computed return tick.
    let mut commits = 0usize;
    while u_server.current_tick() <= expected_return + 1 {
        server.tick(&mut u_server);
        mirror.tick(&mut u_mirror);
        commits += server.take_construction_outputs().commits.len();
        assert_eq!(
            server.state_hash(&u_server),
            mirror.state_hash(&u_mirror),
            "peers converge after the recall"
        );
    }
    assert_eq!(
        commits, 0,
        "apply_at_tick == arrival+1 → cancel wins, the commit is suppressed"
    );
    assert_eq!(
        server
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
            .in_flight,
        0,
        "the recalled drone landed at its turn-around return tick — pool freed"
    );
    assert_eq!(
        server
            .construction()
            .world_construction_flights(world)
            .active_count(),
        0,
        "landing dropped the flight"
    );
}

/// The cancel/arrival tick boundary, locked half: a cancel whose apply lands at
/// `apply_at_tick == arrival_tick + 2` — i.e. applied at `current == arrival_tick
/// + 1`, one tick *after* the flight flipped `Returning` (and the born-config
/// commit fired) — is **locked out** (`CancelLocked`) on every peer; the build
/// proceeds. `state_hash` converges every tick.
#[test]
fn cancel_at_arrival_plus_two_locks_out_and_build_proceeds_both_peers() {
    let (mut server, mut u_server, mut mirror, mut u_mirror, world, ghost, arrival) =
        dispatch_ghost_server_and_mirror();
    // Run THROUGH the arrival tick: at current == arrival the advance flips the
    // flight Outbound → Returning + (server) emits its commit. Stop at current ==
    // arrival + 1.
    let mut commits = 0usize;
    while u_server.current_tick() <= arrival {
        server.tick(&mut u_server);
        mirror.tick(&mut u_mirror);
        commits += server.take_construction_outputs().commits.len();
        assert_eq!(
            server.state_hash(&u_server),
            mirror.state_hash(&u_mirror),
            "peers lockstep through arrival"
        );
    }
    assert_eq!(u_server.current_tick(), arrival + 1);
    assert_eq!(commits, 1, "the born-config commit fired at arrival");

    // Cancel on BOTH peers at current == arrival + 1 (apply_at_tick == arrival +
    // 2): the flight is already Returning ⇒ locked out.
    let cs =
        apply_wire_ghost_batch(&u_server, &mut server, &(), world, vec![cancel(ghost, 0)]).unwrap();
    let cm =
        apply_wire_ghost_batch(&u_mirror, &mut mirror, &(), world, vec![cancel(ghost, 0)]).unwrap();
    for (peer, o) in [("server", &cs), ("mirror", &cm)] {
        assert_eq!(o.operation_failures.len(), 1, "{peer} cancel locked out");
        assert!(
            o.operation_failures[0].1.reason.contains("CancelLocked"),
            "{peer}: {}",
            o.operation_failures[0].1.reason
        );
    }
    assert_eq!(
        server
            .construction()
            .world_construction_flights(world)
            .active_count(),
        1,
        "the flight is still returning home (build committed)"
    );
    assert_eq!(
        server.state_hash(&u_server),
        mirror.state_hash(&u_mirror),
        "peers identical after the locked-out cancel"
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
    )
    .unwrap();
    let g0 = GhostId::from_segment(segment, 0);
    let outcome =
        apply_wire_ghost_batch(&universe, &mut spatial, &(), world, vec![cancel(g0, 9)]).unwrap();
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
// Capacity-limited construction-flight storage + the capacity config op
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

/// Lowering a world's capacity below a *live* `in_flight` (via
/// `SetConstructionCapacity` while a drone is dispatched) clamps `available()`
/// to 0 without underflow, preserves the in-flight drone, and lets it still
/// return — the saturating path exercised through the real dispatch/advance
/// flow, not just a `ConstructionDronePool` struct literal.
#[test]
fn lowering_capacity_below_in_flight_saturates_and_drone_still_returns() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);

    place_test_depot(&mut spatial, world, segment_id, 1);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe); // place + dispatch (one drone Outbound)
    let outs = spatial.take_construction_outputs();
    let return_tick = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched { return_tick, .. } => *return_tick,
        other => panic!("expected GhostDispatched, got {other:?}"),
    };
    let pool = spatial.construction().world_depot(world).unwrap().pool;
    assert_eq!((pool.total, pool.in_flight, pool.available()), (1, 1, 0));

    // Lower the fleet to 0 while the drone is still out (retune of the live
    // depot's pool).
    assert!(spatial.set_construction_capacity(world, 0));
    let pool = spatial.construction().world_depot(world).unwrap().pool;
    assert_eq!(
        (pool.total, pool.in_flight, pool.available()),
        (0, 1, 0),
        "total drops below the live in_flight; available saturates to 0, in_flight preserved"
    );

    // Advance past the return tick: the drone returns, decrementing in_flight
    // without underflowing the now-smaller total.
    while universe.current_tick() <= return_tick {
        spatial.tick(&mut universe);
        let _ = spatial.take_construction_outputs();
    }
    let pool = spatial.construction().world_depot(world).unwrap().pool;
    assert_eq!(
        (pool.total, pool.in_flight, pool.available()),
        (0, 0, 0),
        "returned drone decremented in_flight to 0, no underflow"
    );
    assert_eq!(
        spatial
            .construction()
            .world_construction_flights(world)
            .active_count(),
        0,
        "flight completed + freed its slot"
    );
}

/// Two pool-freeing paths — a recall (cancel-while-Outbound = turn-around)
/// on one flight and the return-completion of another — each decrement
/// `in_flight` exactly once (no double-decrement, no underflow). The
/// turn-around itself frees **nothing** (the drone flies home; its slot frees
/// at landing). Driven on the `ConstructionSubsystem` decider primitives
/// directly to control the timing.
#[test]
fn recall_and_return_each_free_the_pool_exactly_once() {
    let mut sub = ConstructionSubsystem::new();
    let world = WorldId(0);
    let seg = SegmentId {
        index: 0,
        generation: 0,
    };
    let g_a = GhostId::from_segment(seg, 0);
    let g_b = GhostId::from_segment(seg, 1);
    assert!(sub.place_depot(
        world,
        ConstructionDepot {
            segment: seg,
            coords: GlobalPosition::at_origin(0, 0),
            pool: ConstructionDronePool {
                total: 2,
                in_flight: 0
            },
            power_buffer: PowerBufferId::NONE,
            power_buffer_generation: PowerBufferGeneration::ZERO,
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
        },
    ));
    sub.enqueue_build(world, g_a);
    sub.enqueue_build(world, g_b);

    // A: Outbound, arrives at 10 / returns at 20. B: Outbound, arrives at 5 /
    // returns at 10.
    let fa = sub.dispatch_ghost(world, g_a, 0, 10, 20, 0).unwrap();
    let _fb = sub.dispatch_ghost(world, g_b, 0, 5, 10, 0).unwrap();
    assert_eq!(sub.world_depot(world).unwrap().pool.in_flight, 2);

    // Tick 5: B flips Outbound → Returning; nothing completes yet.
    let arrived = sub.advance_flights(5);
    assert_eq!(
        arrived,
        vec![ConstructionArrival {
            world,
            ghost: g_b,
            reserved_energy: 0
        }]
    );
    assert_eq!(sub.world_depot(world).unwrap().pool.in_flight, 2);

    // Tick 10: turn A (still Outbound) around AND B reaches its return tick in
    // the same step. The turn-around frees nothing — A flips Returning with the
    // symmetric return tick 10 + (10 − 0) = 20 — while the advance completes B.
    assert_eq!(
        sub.turn_around(world, fa, 10),
        Some(0),
        "A was a live Outbound flight (stamped energy returned)"
    );
    assert_eq!(
        sub.world_depot(world).unwrap().pool.in_flight,
        2,
        "the turn-around frees nothing — A still flies home"
    );
    assert_eq!(
        sub.world_construction_flights(world).return_tick(fa),
        Some(20),
        "A retraces the 10 ticks it covered"
    );
    let arrived = sub.advance_flights(10);
    assert!(
        arrived.is_empty(),
        "A turned around, B already Returning — no fresh arrival"
    );
    assert_eq!(
        sub.world_depot(world).unwrap().pool.in_flight,
        1,
        "B's return freed exactly one"
    );

    // Tick 20: A lands from its turn-around — the second free; each flight
    // freed the pool exactly once.
    assert!(sub.advance_flights(20).is_empty());
    assert_eq!(
        sub.world_depot(world).unwrap().pool.in_flight,
        0,
        "A's landing freed the second; each flight freed the pool exactly once"
    );
    assert_eq!(
        sub.world_construction_flights(world).active_count(),
        0,
        "both flight slots gone"
    );
}

/// `remove_world_cache` scrubs the world's construction buckets (build queue /
/// depot / in-flight flights / build time / transport-cost config). This is the
/// seam shared by
/// world removal (`on_world_removed`, both peers) and client world-unsubscribe
/// (`handle_world_unsubscribed_inner`), so the per-world construction state is
/// dropped on both paths instead of being stranded for a recycled `WorldId`.
#[test]
fn remove_world_cache_scrubs_construction_buckets() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);
    place_test_depot(&mut spatial, world, segment_id, 2);
    spatial.set_construction_build_time(world, 7);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe); // place + dispatch → depot + flight populated
    let _ = spatial.take_construction_outputs();
    assert!(spatial.construction().world_depot(world).is_some());
    assert_eq!(spatial.construction().world_build_time(world), 7);
    assert!(
        !spatial
            .construction()
            .world_construction_flights(world)
            .is_empty(),
        "a flight is in progress"
    );

    spatial.remove_world_cache(&mut universe, world);

    assert!(
        spatial.construction().is_empty(),
        "no construction state remains for any world"
    );
    assert!(spatial.construction().world_depot(world).is_none());
    assert_eq!(spatial.construction().world_build_time(world), 0);
    assert!(spatial.construction().world_build_queue(world).is_empty());
    assert!(
        spatial
            .construction()
            .world_construction_flights(world)
            .is_empty()
    );
}

/// The dedicated construction-flight SoA's read-only surface: a freshly-`new()`
/// array is empty.
#[test]
fn construction_flight_arrays_empty_surface() {
    let flights = ConstructionFlightArrays::new();
    assert!(flights.is_empty());
    assert_eq!(flights.capacity(), 0);
    assert_eq!(flights.active_count(), 0);
    assert_eq!(flights, ConstructionFlightArrays::default());
}

/// `GhostOp::SetConstructionCapacity` applies as a config-class op: it sets the
/// depot pool's `ConstructionDronePool.total` (capacity is a depot property —
/// the depot must already be placed), allocates no id_mapping, and carries no
/// per-op failure. A second set overwrites `total`.
#[test]
fn apply_wire_ghost_batch_set_construction_capacity() {
    let mut spatial = SpatialSim::new();
    let (universe, world, segment) = build_universe_with_segment(&mut spatial);
    // Capacity lives on the depot: place a zero-capacity depot first (the op
    // is a per-op `NoDepot` failure without one).
    place_test_depot(&mut spatial, world, segment, 0);
    assert_eq!(
        spatial.construction().world_depot(world).map(|d| d.pool),
        Some(ConstructionDronePool {
            total: 0,
            in_flight: 0
        }),
        "the fresh depot starts with no drones"
    );

    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::SetConstructionCapacity { count: 4 }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert!(
        outcome.id_mappings.placements.is_empty(),
        "a capacity config allocates no ghost id"
    );
    assert_eq!(
        spatial.construction().world_depot(world).map(|d| d.pool),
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
    )
    .unwrap();
    assert_eq!(
        spatial
            .construction()
            .world_depot(world)
            .unwrap()
            .pool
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
    let (su, world, seg) = build_universe_with_segment(&mut server);
    let mut client = SpatialSim::new_client_mirror();
    let (cu, _w, _s) = build_universe_with_segment(&mut client);
    // Capacity is a depot property: both peers hold the identical replicated
    // depot before the op.
    place_test_depot(&mut server, world, seg, 0);
    place_test_depot(&mut client, world, seg, 0);

    let op = || vec![GhostOp::SetConstructionCapacity { count: 3 }];
    apply_wire_ghost_batch(&su, &mut server, &(), world, op()).unwrap();
    apply_wire_ghost_batch(&cu, &mut client, &(), world, op()).unwrap();

    assert_eq!(
        server.world_state_hash(&su, world),
        client.world_state_hash(&cu, world),
        "the replicated pool converges in the per-world spatial checksum",
    );
}

/// `ConstructionFlightArrays` allocation surface: `push`
/// free-list reuse, `remove` idempotence, and the per-slot getters.
#[test]
fn construction_flight_arrays_push_remove_freelist() {
    use factory_drone::ConstructionFlightState;
    use factory_types::FlightId;

    let mut f = ConstructionFlightArrays::new();
    let g0 = GhostId::from_segment(SegmentId::new(1, 0), 3);
    let f0 = f.push(g0, 5, 15, 25, 7, ConstructionFlightState::Outbound);
    assert_eq!(f0, FlightId(0));
    assert_eq!(f.active_count(), 1);
    assert_eq!(f.ghost_id(f0), Some(g0));
    assert_eq!(f.state(f0), Some(ConstructionFlightState::Outbound));
    assert_eq!(f.dispatch_tick(f0), Some(5));
    assert_eq!(f.arrival_tick(f0), Some(15));
    assert_eq!(f.return_tick(f0), Some(25));
    assert_eq!(f.reserved_energy(f0), Some(7));

    // Mutate state; remove; getters go `None`; free-list reuses the slot.
    assert!(f.set_state(f0, ConstructionFlightState::Returning));
    assert_eq!(f.state(f0), Some(ConstructionFlightState::Returning));
    assert!(f.remove(f0));
    assert!(!f.is_active_slot(f0));
    assert_eq!(f.state(f0), None);
    assert!(!f.remove(f0), "idempotent re-remove");

    let g1 = GhostId::from_segment(SegmentId::new(2, 0), 9);
    let f1 = f.push(g1, 30, 40, 50, 0, ConstructionFlightState::Outbound);
    assert_eq!(f1, f0, "free-list reuses the tombstoned slot");
    assert_eq!(f.ghost_id(f1), Some(g1));
    assert_eq!(f.capacity(), 1, "reuse did not grow the arrays");
    let live: Vec<FlightId> = f.active_flight_ids().collect();
    assert_eq!(live, vec![FlightId(0)]);
}

/// Server dispatch ⇄ client-mirror `mirror_apply_ghost_dispatched` converge
/// byte-for-byte: the server's pool-limited dispatch and the
/// mirror's replay of the broadcast `GhostDispatched` lay down the identical
/// flight slot / pool `in_flight` / ghost state, so the per-world spatial hash
/// matches — the lockstep contract for the build-start transition.
#[test]
fn server_dispatch_and_mirror_dispatched_converge() {
    let mut server = SpatialSim::new();
    let (mut su, world, segment) = build_universe_with_segment(&mut server);
    let mut mirror = SpatialSim::new_client_mirror();
    let (mut cu, _w, _s) = build_universe_with_segment(&mut mirror);

    // Server: seed a 1-drone depot, place + dispatch via the decider.
    place_test_depot(&mut server, world, segment, 1);
    server.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    server.tick(&mut su);
    let outs = server.take_construction_outputs();
    // Recover the broadcast events the bridge would ship.
    let placed = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced {
            ghost_id,
            world,
            spec,
            coords,
            target_segment,
        } => (
            *ghost_id,
            *world,
            spec.as_ref().clone(),
            *coords,
            *target_segment,
        ),
        other => panic!("expected GhostPlaced, got {other:?}"),
    };
    let dispatched = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id,
            world,
            flight,
            reserved_energy,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ..
        } => (
            *ghost_id,
            *world,
            *flight,
            *reserved_energy,
            *dispatch_tick,
            *arrival_tick,
            *return_tick,
        ),
        other => panic!("expected GhostDispatched, got {other:?}"),
    };

    // Mirror: the depot is replicated state (place the identical one directly
    // here), advance the same tick, then replay the broadcast place + dispatch.
    place_test_depot(&mut mirror, world, segment, 1);
    mirror.tick(&mut cu);
    let (gid, gw, spec, coords, target) = placed;
    mirror.mirror_apply_ghost_placed(gid, gw, spec, coords, target);
    let (dgid, dw, flight, energy, dt, at, rt) = dispatched;
    mirror.mirror_apply_ghost_dispatched(dgid, dw, flight, energy, dt, at, rt);

    assert_eq!(
        server.world_state_hash(&su, world),
        mirror.world_state_hash(&cu, world),
        "server dispatch and mirror replay converge byte-for-byte",
    );
}

/// Orphan cleanup: removing a ghost's segment mid-flight **turns the
/// `Outbound` flight around** on the next tick (the destination is gone, so
/// the drone flies home — the pool slot frees at its landing, not instantly);
/// an un-dispatched (Intent) ghost's queue entry is dropped (so the dispatch
/// loop can't stall on a vanished ghost).
#[test]
fn reconcile_turns_orphaned_flights_around_and_drops_queue_entries() {
    // (a) Construction orphan: dispatched ghost's segment removed → the flight
    // turns around; the pool frees at the computed return tick.
    {
        let mut spatial = SpatialSim::new();
        let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
        // Anchor the depot on a SECOND segment so removing the ghost's segment
        // orphans only the ghost (a dead depot segment is the separate
        // depot-teardown disposition, which drops the flights with the depot).
        let depot_segment = {
            let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
            let seg = SegmentBuilder::new()
                .storage(100, cfg)
                .build_for_world(&universe, world);
            spatial.add_segment(&mut universe, world, seg).unwrap()
        };
        place_test_depot(&mut spatial, world, depot_segment, 1);
        spatial.request_ghost_placement(
            world,
            segment,
            ConstructionSpec::FluidNode.into(),
            GlobalPosition::at_origin(0, 0),
        );
        spatial.tick(&mut universe); // dispatch (at tick 0)
        let flight = match &spatial.take_construction_outputs().dispatches[0] {
            ConstructionEvent::GhostDispatched { flight, .. } => *flight,
            other => panic!("expected GhostDispatched, got {other:?}"),
        };
        assert_eq!(
            spatial
                .construction()
                .world_depot(world)
                .unwrap()
                .pool
                .in_flight,
            1
        );
        assert!(spatial.remove_segment(&mut universe, segment));
        let removal_tick = universe.current_tick();
        spatial.tick(&mut universe); // pre_core reconcile turns the orphan around
        assert_eq!(
            spatial
                .construction()
                .world_construction_flights(world)
                .state(flight),
            Some(ConstructionFlightState::Returning),
            "the orphaned Outbound flight turned around (flies home)"
        );
        assert_eq!(
            spatial
                .construction()
                .world_construction_flights(world)
                .return_tick(flight),
            // Turned at the reconcile of pre-increment `removal_tick`:
            // return = now + (now − dispatch), dispatch was tick 0.
            Some(removal_tick + removal_tick),
            "the drone retraces the distance it covered"
        );
        // The render entry mirrors the turn-around: the orphan-reconcile loop
        // flips it Returning so the renderer draws the retrace home. Without
        // that flip it would stay Outbound and keep drawing the full
        // there-and-back to the now dead-segment ghost until the margin sweep.
        let render: Vec<_> = spatial.active_construction_flights().collect();
        assert_eq!(render.len(), 1, "one in-motion construction render entry");
        assert_eq!(
            render[0].status,
            ConstructionFlightRenderStatus::Returning,
            "render entry flipped to Returning at the orphan turn-around"
        );
        assert_eq!(
            render[0].return_tick,
            removal_tick + removal_tick,
            "render entry carries the re-stamped symmetric return"
        );
        assert_eq!(
            spatial
                .construction()
                .world_depot(world)
                .unwrap()
                .pool
                .in_flight,
            1,
            "the pool slot stays claimed until the drone lands"
        );
        spatial.tick(&mut universe); // the advance at the return tick lands it
        assert_eq!(
            spatial
                .construction()
                .world_construction_flights(world)
                .active_count(),
            0,
            "landing freed the flight slot"
        );
        assert_eq!(
            spatial
                .construction()
                .world_depot(world)
                .unwrap()
                .pool
                .in_flight,
            0,
            "pool freed at the turned-around flight's landing"
        );
    }
    // (b) Intent orphan: un-dispatched ghost's segment removed → queue entry dropped.
    {
        let mut spatial = SpatialSim::new();
        let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
        spatial.request_ghost_placement(
            world,
            segment,
            ConstructionSpec::FluidNode.into(),
            GlobalPosition::at_origin(0, 0),
        );
        spatial.tick(&mut universe); // place (no capacity ⇒ stays queued)
        assert_eq!(spatial.construction().world_build_queue(world).len(), 1);
        assert!(spatial.remove_segment(&mut universe, segment));
        spatial.tick(&mut universe); // pre_core reconcile drops the orphan queue entry
        assert!(
            spatial.construction().world_build_queue(world).is_empty(),
            "orphan Intent ghost dropped from the build queue"
        );
    }
}

/// The spatial-tier build-time config op round-trips through
/// `world_build_time`, is folded into the per-world checksum, and `0` ≡ absent
/// (hash-invariant), matching the capacity-pool empty-vs-absent discipline.
#[test]
fn set_construction_build_time_roundtrips_and_hashes() {
    let mut spatial = SpatialSim::new();
    let (universe, world, _segment_id) = build_universe_with_segment(&mut spatial);

    // Default is 0 (absent ≡ today's behavior).
    assert_eq!(spatial.construction().world_build_time(world), 0);
    let h0 = spatial.world_state_hash(&universe, world);

    spatial.set_construction_build_time(world, 25);
    assert_eq!(spatial.construction().world_build_time(world), 25);
    let h25 = spatial.world_state_hash(&universe, world);
    assert_ne!(h0, h25, "build time is hashed into the per-world checksum");

    // Reset to 0 clears the entry → byte-identical to never-set (absent ≡ 0).
    spatial.set_construction_build_time(world, 0);
    assert_eq!(spatial.construction().world_build_time(world), 0);
    assert_eq!(
        spatial.world_state_hash(&universe, world),
        h0,
        "reset-to-0 is byte-identical to never-set (absent ≡ 0)"
    );
}

/// The bridge's `Construction → Building { add_apply_tick,
/// add_handle }` transition (`mark_ghost_building`) records the linkage on the
/// hashed row, and `collect_building_ghost_links` rebuilds the `add_handle →
/// ghost` index from the installed rows — the source of truth (a resyncing
/// client rebuilds `ghost_add_handles` from this).
#[test]
fn mark_ghost_building_sets_state_and_collects_link() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);
    place_test_depot(&mut spatial, world, segment_id, 1);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe); // place + dispatch (ghost → Construction { flight })
    let outs = spatial.take_construction_outputs();
    let ghost_id = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced { ghost_id, .. } => *ghost_id,
        other => panic!("expected GhostPlaced, got {other:?}"),
    };

    // No Building rows yet → no linkage to rebuild.
    assert!(spatial.collect_building_ghost_links().is_empty());

    // Simulate the bridge's Construction → Building transition.
    let handle = ScheduledMutationHandle(42);
    let add_apply_tick = 123;
    assert!(spatial.mark_ghost_building(ghost_id, add_apply_tick, handle));
    assert_eq!(
        spatial.ghost_row_status(ghost_id).map(|(_, s)| s),
        Some(GhostState::Building {
            add_apply_tick,
            add_handle: handle,
        }),
    );

    // The linkage is now rebuildable from the canonical row.
    assert_eq!(
        spatial.collect_building_ghost_links(),
        vec![(handle, ghost_id)],
    );
}

/// A `CancelGhost` on a `Building` ghost whose born-config `Add`
/// has NOT yet applied (`apply_tick < add_apply_tick`) cancels the committed
/// build — drops the ghost row (both peers) and requests the server bridge to
/// `cancel_scheduled` the `Add` (server-only `pending_add_cancels`).
#[test]
fn cancel_building_window_open_requests_add_cancel_and_removes() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);
    place_test_depot(&mut spatial, world, segment_id, 1);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe); // place + dispatch
    let ghost_id = match &spatial.take_construction_outputs().placements[0] {
        ConstructionEvent::GhostPlaced { ghost_id, .. } => *ghost_id,
        other => panic!("expected GhostPlaced, got {other:?}"),
    };

    // Transition to Building with a far-future `add_apply_tick` (window open).
    let handle = ScheduledMutationHandle(77);
    let add_apply_tick = universe.current_tick() + 50;
    assert!(spatial.mark_ghost_building(ghost_id, add_apply_tick, handle));

    // Cancel: apply_tick (current+1) < add_apply_tick ⇒ cancel-of-committed-Add.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![cancel(ghost_id, 0)],
    )
    .unwrap();
    assert!(
        outcome.operation_failures.is_empty(),
        "cancel succeeded (window open): {:?}",
        outcome.operation_failures
    );
    // The ghost row is gone, and the bridge has an Add-cancel request queued.
    assert!(
        spatial.ghost_row_status(ghost_id).is_none(),
        "ghost row removed"
    );
    assert_eq!(
        spatial.take_add_cancel_requests(),
        vec![handle],
        "the scheduled Add's cancel was requested"
    );
}

/// A `CancelGhost` on a `Building` ghost whose `Add` already
/// applies this tick (`apply_tick >= add_apply_tick`) is `CancelLocked` — the
/// build won the race; no Add-cancel is requested and the row stays.
#[test]
fn cancel_building_window_closed_locks() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment_id) = build_universe_with_segment(&mut spatial);
    place_test_depot(&mut spatial, world, segment_id, 1);
    spatial.request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe); // place + dispatch
    let ghost_id = match &spatial.take_construction_outputs().placements[0] {
        ConstructionEvent::GhostPlaced { ghost_id, .. } => *ghost_id,
        other => panic!("expected GhostPlaced, got {other:?}"),
    };

    // Building with `add_apply_tick == apply_tick` (the boundary): the Add drains
    // before the cancel in the same call ⇒ locked.
    let handle = ScheduledMutationHandle(77);
    let add_apply_tick = universe.current_tick() + 1; // == apply_tick
    assert!(spatial.mark_ghost_building(ghost_id, add_apply_tick, handle));

    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![cancel(ghost_id, 0)],
    )
    .unwrap();
    assert_eq!(
        outcome.operation_failures.len(),
        1,
        "CancelLocked at the boundary"
    );
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("CancelLocked"),
        "reason: {}",
        outcome.operation_failures[0].1.reason
    );
    // The ghost stays (still Building) and no Add-cancel was requested.
    assert!(
        matches!(
            spatial.ghost_row_status(ghost_id).map(|(_, s)| s),
            Some(GhostState::Building { .. })
        ),
        "ghost still Building (locked)"
    );
    assert!(
        spatial.take_add_cancel_requests().is_empty(),
        "no Add-cancel requested"
    );
}

// =============================================================================
// Construction-flight render registry + ghost render generation (GH #208, S2).
//
// The render registries are excluded from the determinism oracle (never
// hashed / saved / wired); these tests pin population, the lifecycle flips,
// the both-peer identity contract, and the per-segment ghost cursor sweep.
// =============================================================================

/// Setup + dispatch of one bill-less ghost on a fresh 1-drone-depot server.
struct Dispatched {
    server: SpatialSim,
    universe: Universe,
    world: WorldId,
    segment: SegmentId,
    ghost_id: GhostId,
    flight: FlightId,
    dispatch_tick: Ticks,
    arrival_tick: Ticks,
    return_tick: Ticks,
    depot_coords: GlobalPosition,
    ghost_coords: GlobalPosition,
}

fn dispatch_one_ghost() -> Dispatched {
    let mut server = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut server);
    let depot_coords = GlobalPosition::at_origin(0, 0);
    let ghost_coords = GlobalPosition::at_origin(5, 0);
    place_test_depot(&mut server, world, segment, 1);
    server.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        ghost_coords,
    );
    let dispatch_tick = universe.current_tick();
    server.tick(&mut universe);
    let outs = server.take_construction_outputs();
    let (ghost_id, flight, arrival_tick, return_tick) = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id,
            flight,
            arrival_tick,
            return_tick,
            ..
        } => (*ghost_id, *flight, *arrival_tick, *return_tick),
        other => panic!("expected GhostDispatched, got {other:?}"),
    };
    Dispatched {
        server,
        universe,
        world,
        segment,
        ghost_id,
        flight,
        dispatch_tick,
        arrival_tick,
        return_tick,
        depot_coords,
        ghost_coords,
    }
}

#[test]
fn dispatch_opens_outbound_construction_render_entry() {
    let d = dispatch_one_ghost();
    let entries: Vec<_> = d.server.active_construction_flights().copied().collect();
    assert_eq!(
        entries.len(),
        1,
        "one render entry per in-flight construction drone"
    );
    let e = entries[0];
    assert_eq!(e.ghost_id, d.ghost_id);
    assert_eq!(e.origin, d.depot_coords, "origin = the launching depot");
    assert_eq!(e.dest, d.ghost_coords, "dest = the ghost build coords");
    assert_eq!(e.dispatch_tick, d.dispatch_tick);
    assert_eq!(e.arrival_tick, d.arrival_tick);
    assert_eq!(e.return_tick, d.return_tick);
    assert_eq!(e.status, ConstructionFlightRenderStatus::Outbound);
    assert!(
        d.server.construction_render_generation() > 0,
        "dispatch bumped the construction render cursor",
    );
}

#[test]
fn construction_flight_render_both_peers_converge() {
    // Server dispatch and mirror replay lay down byte-identical render
    // entries (the both-peer population contract, with zero new wire data).
    let mut server = SpatialSim::new();
    let (mut su, world, segment) = build_universe_with_segment(&mut server);
    let mut mirror = SpatialSim::new_client_mirror();
    let (mut cu, _w, _s) = build_universe_with_segment(&mut mirror);
    let ghost_coords = GlobalPosition::at_origin(5, 0);

    place_test_depot(&mut server, world, segment, 1);
    server.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        ghost_coords,
    );
    server.tick(&mut su);
    let outs = server.take_construction_outputs();
    let placed = match &outs.placements[0] {
        ConstructionEvent::GhostPlaced {
            ghost_id,
            world,
            spec,
            coords,
            target_segment,
        } => (
            *ghost_id,
            *world,
            spec.as_ref().clone(),
            *coords,
            *target_segment,
        ),
        other => panic!("expected GhostPlaced, got {other:?}"),
    };
    let dispatched = match &outs.dispatches[0] {
        ConstructionEvent::GhostDispatched {
            ghost_id,
            world,
            flight,
            reserved_energy,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ..
        } => (
            *ghost_id,
            *world,
            *flight,
            *reserved_energy,
            *dispatch_tick,
            *arrival_tick,
            *return_tick,
        ),
        other => panic!("expected GhostDispatched, got {other:?}"),
    };

    place_test_depot(&mut mirror, world, segment, 1);
    mirror.tick(&mut cu);
    let (gid, gw, spec, coords, target) = placed;
    mirror.mirror_apply_ghost_placed(gid, gw, spec, coords, target);
    let (dgid, dw, flight, energy, dt, at, rt) = dispatched;
    mirror.mirror_apply_ghost_dispatched(dgid, dw, flight, energy, dt, at, rt);

    let s: Vec<_> = server.active_construction_flights().copied().collect();
    let m: Vec<_> = mirror.active_construction_flights().copied().collect();
    assert_eq!(s.len(), 1);
    assert_eq!(
        s, m,
        "server dispatch and mirror replay hold byte-identical render entries",
    );
    assert_eq!(s[0].origin, GlobalPosition::at_origin(0, 0));
    assert_eq!(s[0].dest, ghost_coords);
    assert_eq!(s[0].status, ConstructionFlightRenderStatus::Outbound);
}

#[test]
fn recall_flips_construction_render_returning() {
    let mut d = dispatch_one_ghost();
    // Advance a couple ticks (still well before arrival) so the symmetric
    // turn-around is a non-degenerate re-stamp.
    d.server.tick(&mut d.universe);
    d.server.tick(&mut d.universe);
    let now = d.universe.current_tick();
    d.server
        .recall_ghost_flight(&d.universe, d.ghost_id, d.flight);

    let entries: Vec<_> = d.server.active_construction_flights().copied().collect();
    assert_eq!(
        entries.len(),
        1,
        "recall keeps the render entry (flies home)"
    );
    assert_eq!(entries[0].status, ConstructionFlightRenderStatus::Returning);
    assert_eq!(
        entries[0].return_tick,
        now + (now - d.dispatch_tick),
        "return re-stamped to the symmetric turn-around",
    );
}

#[test]
fn abort_flips_construction_render_returning() {
    let mut d = dispatch_one_ghost();
    let abort_return = d.dispatch_tick + 3;
    // A minimal bill-less DispatchAborted (empty deposit-backs ⇒ the material
    // fields are unread at apply); both peers apply this shared path.
    let event = ConstructionEvent::DispatchAborted {
        ghost_id: d.ghost_id,
        world: d.world,
        flight: d.flight,
        return_tick: abort_return,
        material_segment: d.segment,
        material_station: SlotBankId::NONE,
        material_station_generation: SlotBankGeneration::default(),
        deposit_at_tick: abort_return,
        deposit_backs: Vec::new(),
    };
    d.server.apply_dispatch_aborted(&d.universe, &event);

    let entries: Vec<_> = d.server.active_construction_flights().copied().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].status, ConstructionFlightRenderStatus::Returning);
    assert_eq!(
        entries[0].return_tick, abort_return,
        "abort re-stamps the absolute wire return_tick",
    );
}

#[test]
fn depot_teardown_marks_terminated_then_margin_sweeps() {
    let mut d = dispatch_one_ghost();
    // RemoveConstructionDepot tears the depot + its flights down.
    assert!(d.server.remove_construction_depot(&d.universe, d.world));
    let entries: Vec<_> = d.server.active_construction_flights().copied().collect();
    assert_eq!(
        entries.len(),
        1,
        "the render entry lingers as the vanish marker"
    );
    assert_eq!(
        entries[0].status,
        ConstructionFlightRenderStatus::Terminated
    );

    // The Terminated entry rides the normal margin sweep (return_tick + 4);
    // tick well past it and the entry is gone.
    while d.universe.current_tick() <= d.return_tick + 6 {
        d.server.tick(&mut d.universe);
    }
    assert_eq!(
        d.server.active_construction_flights().count(),
        0,
        "Terminated entry swept past return_tick + margin",
    );
}

#[test]
fn world_removal_drops_construction_render() {
    let mut d = dispatch_one_ghost();
    assert_eq!(d.server.active_construction_flights().count(), 1);
    d.server.remove_world_cache(&mut d.universe, d.world);
    assert_eq!(
        d.server.active_construction_flights().count(),
        0,
        "world removal drops the world's render entries (no cancel-wire path)",
    );
}

#[test]
fn ghost_render_generation_bumps_on_each_mutation() {
    // Direct GhostArrays mutation kinds each bump the segment cursor.
    let seg = SegmentId::new(0, 0);
    let mut spatial = SpatialSim::new();
    let spec = || GhostSpec::new(ConstructionSpec::FluidNode);

    let g0 = spatial.ghost_render_generation(seg);
    let (gid, _) = spatial.place_ghost(WorldId(0), seg, spec(), GlobalPosition::at_origin(0, 0));
    let g1 = spatial.ghost_render_generation(seg);
    assert!(g1 > g0, "push bumped");

    spatial.reconfigure_ghost(gid, spec());
    let g2 = spatial.ghost_render_generation(seg);
    assert!(g2 > g1, "reconfigure bumped");

    // remove_ghost with a universe that doesn't know the seeded segment: the
    // row removal still bumps (world_for_segment None only skips remove_build).
    spatial.remove_ghost(&Universe::new_sequential(), gid);
    assert!(spatial.ghost_render_generation(seg) > g2, "remove bumped");
}

#[test]
fn dispatch_bumps_ghost_render_generation() {
    // The Intent → Construction state flip changes a rendered ghost field.
    let d = dispatch_one_ghost();
    assert!(
        d.server.ghost_render_generation(d.segment) > 0,
        "place + dispatch bumped the ghost render cursor",
    );
}

#[test]
fn world_bundle_rebuild_skips_torn_down_ghost() {
    // Dispatch two ghosts, tear one ghost row down, then replay the world
    // bundle: the live-ghost flight rebuilds (dest present), the torn-down
    // ghost's flight is skipped (the #208 best-effort degrade).
    let mut server = SpatialSim::new();
    let (mut su, world, segment) = build_universe_with_segment(&mut server);
    place_test_depot(&mut server, world, segment, 2);
    let coords_a = GlobalPosition::at_origin(5, 0);
    let coords_b = GlobalPosition::at_origin(9, 0);
    server.request_ghost_placement(world, segment, ConstructionSpec::FluidNode.into(), coords_a);
    server.request_ghost_placement(world, segment, ConstructionSpec::FluidNode.into(), coords_b);
    server.tick(&mut su);
    let dispatches: Vec<GhostId> = server
        .take_construction_outputs()
        .dispatches
        .iter()
        .map(|e| match e {
            ConstructionEvent::GhostDispatched { ghost_id, .. } => *ghost_id,
            other => panic!("expected GhostDispatched, got {other:?}"),
        })
        .collect();
    assert_eq!(dispatches.len(), 2);
    assert_eq!(server.active_construction_flights().count(), 2);

    // Tear the SECOND ghost's row down (its flight's dest becomes unreadable).
    let torn = dispatches[1];
    assert!(server.remove_ghost(&su, torn));

    // Capture this world's bundle pieces and replay them (self-resync): the
    // rebuild reads depot coords (origin) + ghost coords (dest).
    let seg_spatial = server.segment_spatial_touching_world(&su, world);
    let flights = server.construction().world_construction_flights(world);
    let depot = server.construction().world_depot(world);
    let queue = server.construction().world_build_queue(world).to_vec();
    let world_segments: Vec<SegmentId> = vec![segment];
    server.apply_spatial_world_bundle(
        &su,
        world,
        &world_segments,
        vec![],
        seg_spatial,
        queue,
        depot,
        flights,
        0,
        None,
    );

    let rebuilt: Vec<_> = server.active_construction_flights().copied().collect();
    assert_eq!(
        rebuilt.len(),
        1,
        "only the live-ghost flight rebuilds; the torn-down ghost's is skipped",
    );
    assert_eq!(rebuilt[0].ghost_id, dispatches[0]);
    assert_eq!(rebuilt[0].dest, coords_a);
}
