//! Construction-depot behavior tests (GH #192 P1a).
//!
//! Covers the depot half of the construction subsystem: the place/remove
//! wire ops + their validation, the no-depot dispatch gate, distance-based
//! travel (per-ghost `TripCost` + the minimum leg), the power gate + the
//! both-peer synchronous arrival drain + the server ledger (skip-scan,
//! stamped energy, save/restore rebuild), the Option C
//! turn-around-on-cancel pool timing, depot-removal ghost requeue, and
//! server ⇄ mirror lockstep across a depot dispatch.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{ConstructionSpec, Universe};
use factory_drone::mutation::{GhostIdRef, GhostOp, PowerSourceWireRef, apply_wire_ghost_batch};
use factory_drone::{
    ConstructionDepot, ConstructionDronePool, ConstructionEvent, GhostId, GhostState, SpatialSim,
    TransportCostConfig,
};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    CompactEnergy, PowerBufferGeneration, PowerBufferId, PowerBufferRef, SegmentId, Ticks, WorldId,
};

/// A storage-only segment + a freshly-`new()` server `SpatialSim` (no
/// drone networks ⇒ the scheduler is a pure no-op).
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

/// A powered segment buffer in `segment` (the depot's anchor — GH #191
/// P2a): node + passive generator (ample) + an `AddPowerBuffer` batch +
/// world-tier attach, so the core power phase charges it
/// `charge_rate`/tick at 100% satisfaction. Returns the `(id, generation)`
/// claim the depot links.
fn add_charging_buffer(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    world: WorldId,
    segment: SegmentId,
    capacity: CompactEnergy,
    charge_rate: u32,
) -> (PowerBufferId, PowerBufferGeneration) {
    let node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(generator, node)
        .unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(capacity, charge_rate);
    let cr = spatial
        .commit_segment_batch_paired(universe, segment, batch)
        .expect("segment present for charging-buffer add")
        .expect("charging-buffer add should commit");
    let (buffer, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    universe
        .world_mut(world)
        .unwrap()
        .attach_power_buffer(PowerBufferRef::new(segment, buffer), generation.raw(), node)
        .unwrap();
    (buffer, generation)
}

/// A transport-cost config with fixed `static_ticks` travel, energy
/// `static_energy` per one-way trip, and no distance terms — the knobs the
/// timing/power tests below pin exactly.
fn fixed_cost(static_ticks: Ticks, static_energy: CompactEnergy) -> TransportCostConfig {
    TransportCostConfig {
        local_static_energy: static_energy,
        local_energy_per_distance: 0,
        local_static_ticks: static_ticks,
        local_distance_per_tick: 0,
        global_static_energy: static_energy,
        global_energy_per_distance: 0,
        global_static_ticks: static_ticks,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    }
}

/// Places a depot via the trusted seam (no wire validation) with the given
/// pool capacity and power foot (`(PowerBufferId::NONE,
/// PowerBufferGeneration::ZERO)` for an unpowered depot).
fn place_depot(
    spatial: &mut SpatialSim,
    world: WorldId,
    segment: SegmentId,
    capacity: u16,
    power_source: (PowerBufferId, PowerBufferGeneration),
) {
    assert!(spatial.place_construction_depot(
        world,
        ConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            pool: ConstructionDronePool {
                total: capacity,
                in_flight: 0,
            },
            power_buffer: power_source.0,
            power_buffer_generation: power_source.1,
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
        },
    ));
}

/// The unpowered-depot power foot (zero-energy trips only).
const NO_POWER: (PowerBufferId, PowerBufferGeneration) =
    (PowerBufferId::NONE, PowerBufferGeneration::ZERO);

/// Reads the segment buffer's charge.
fn charge(universe: &Universe, segment: SegmentId, buffer: PowerBufferId) -> CompactEnergy {
    let seg_arc = universe.segment(segment).expect("segment exists");
    let seg = seg_arc.lock().unwrap();
    seg.power_buffer_arrays()
        .charge(buffer)
        .expect("buffer exists")
}

/// The `GhostDispatched` events of one tick's outputs.
fn dispatches(outs: &factory_drone::ConstructionOutputs) -> Vec<(GhostId, Ticks, Ticks, Ticks)> {
    outs.dispatches
        .iter()
        .map(|ev| match ev {
            ConstructionEvent::GhostDispatched {
                ghost_id,
                dispatch_tick,
                arrival_tick,
                return_tick,
                ..
            } => (*ghost_id, *dispatch_tick, *arrival_tick, *return_tick),
            other => panic!("expected GhostDispatched, got {other:?}"),
        })
        .collect()
}

// =========================================================================
// Wire ops: place / remove / capacity validation
// =========================================================================

/// `PlaceConstructionDepot` validates + installs; the one-depot-per-world,
/// stale-buffer-ref, non-co-segment-buffer, unknown-segment, and `NoDepot`
/// failure arms all fire per-op with the rest of the batch applying.
#[test]
fn depot_wire_ops_validate_and_apply() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    let (buffer, generation) =
        add_charging_buffer(&mut spatial, &mut universe, world, segment, 10_000, 100);

    // Capacity with no depot: per-op NoDepot failure.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::SetConstructionCapacity { count: 4 }],
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(outcome.operation_failures[0].1.reason.contains("NoDepot"));

    // Stale buffer ref (wrong generation) rejects the place.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source: PowerSourceWireRef {
                segment,
                buffer,
                generation: generation.raw() + 1,
            },
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 2,
        }],
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StalePowerBufferRef")
    );
    assert!(spatial.construction_depot(world).is_none());

    // A buffer outside the depot's anchor segment rejects the place (the
    // co-segment constraint — GH #191 P2a).
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source: PowerSourceWireRef {
                segment: SegmentId::new(99, 0),
                buffer,
                generation: generation.raw(),
            },
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 2,
        }],
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("PowerSourceNotCoSegment")
    );
    assert!(spatial.construction_depot(world).is_none());

    // Unknown segment rejects the place.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment: SegmentId::new(99, 0),
            coords: GlobalPosition::at_origin(0, 0),
            power_source: PowerSourceWireRef {
                segment: SegmentId::new(99, 0),
                buffer,
                generation: generation.raw(),
            },
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 2,
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("UnknownSegment")
    );

    // Happy path installs the depot with the seed capacity.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(0, 0),
            power_source: PowerSourceWireRef {
                segment,
                buffer,
                generation: generation.raw(),
            },
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 2,
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert!(
        outcome.id_mappings.placements.is_empty(),
        "depot ops allocate no ghost id"
    );
    let depot = spatial.construction_depot(world).unwrap();
    assert_eq!(depot.segment, segment);
    assert_eq!(depot.pool.total, 2);
    assert_eq!(depot.power_buffer, buffer);

    // One depot per world.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::PlaceConstructionDepot {
            segment,
            coords: GlobalPosition::at_origin(5, 5),
            power_source: PowerSourceWireRef {
                segment,
                buffer,
                generation: generation.raw(),
            },
            material_station: ConstructionDepot::NO_MATERIAL_STATION,
            material_station_generation: 0,
            capacity: 9,
        }],
    )
    .unwrap();
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("DepotAlreadyPlaced")
    );

    // Capacity retune now succeeds; remove drops the depot; a second
    // remove fails NoDepot.
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![
            GhostOp::SetConstructionCapacity { count: 7 },
            GhostOp::RemoveConstructionDepot,
            GhostOp::RemoveConstructionDepot,
        ],
    )
    .unwrap();
    assert_eq!(outcome.operation_failures.len(), 1);
    assert_eq!(
        outcome.operation_failures[0].0, 2,
        "only the second remove fails"
    );
    assert!(outcome.operation_failures[0].1.reason.contains("NoDepot"));
    assert!(spatial.construction_depot(world).is_none());
}

// =========================================================================
// Dispatch gates
// =========================================================================

/// No depot ⇒ no dispatch (the queue accumulates); placing one un-jams it.
#[test]
fn no_depot_no_dispatch() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    spatial.set_construction_transport_cost(world, fixed_cost(10, 0));

    spatial.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    for _ in 0..3 {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        assert!(outs.dispatches.is_empty(), "no depot ⇒ no dispatch");
    }
    assert_eq!(
        spatial.construction().world_build_queue(world).len(),
        1,
        "the ghost waits in the queue"
    );

    place_depot(&mut spatial, world, segment, 1, NO_POWER);
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    assert_eq!(outs.dispatches.len(), 1, "depot placed ⇒ dispatch");
    assert!(spatial.construction().world_build_queue(world).is_empty());
}

/// Travel time is per-ghost, from the depot→ghost distance; the minimum
/// 2-tick leg clamps a zero/short trip.
#[test]
fn distance_based_travel_per_ghost() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    // Zero static ticks + 1 distance-unit per tick: travel == distance,
    // clamped from below by the 2-tick minimum leg.
    spatial.set_construction_transport_cost(
        world,
        TransportCostConfig {
            local_static_energy: 0,
            local_energy_per_distance: 0,
            local_static_ticks: 0,
            local_distance_per_tick: 1,
            global_static_energy: 0,
            global_energy_per_distance: 0,
            global_static_ticks: 0,
            global_distance_per_tick: 1,
            max_drone_capacity: 0,
        },
    );
    place_depot(&mut spatial, world, segment, 3, NO_POWER);

    // Distances from the depot at (0,0): 5 (3-4-5 triangle), 50, and 0
    // (at the depot — clamped to the 2-tick minimum).
    for coords in [
        GlobalPosition::at_origin(3, 4),
        GlobalPosition::at_origin(30, 40),
        GlobalPosition::at_origin(0, 0),
    ] {
        spatial.request_ghost_placement(world, segment, ConstructionSpec::FluidNode.into(), coords);
    }
    let dispatch_tick = universe.current_tick();
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    let d = dispatches(&outs);
    assert_eq!(d.len(), 3, "all three affordable + drones free");
    // Ascending GhostId order == placement order here.
    let travels: Vec<Ticks> = d.iter().map(|(_, dt, at, _)| at - dt).collect();
    assert_eq!(travels, vec![5, 50, 2], "per-ghost travel; min 2-tick leg");
    for (_, dt, at, rt) in &d {
        assert_eq!(*dt, dispatch_tick);
        assert_eq!(*rt - *at, *at - *dt, "symmetric return leg");
    }
}

/// The power gate: dispatch waits for charge, reservations block
/// double-spending, the skip-scan lets an affordable ghost pass an
/// unaffordable one, and the arrival drain debits exactly the stamp.
#[test]
fn power_gates_dispatch_reserves_and_drains() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    let buffer = add_charging_buffer(&mut spatial, &mut universe, world, segment, 10_000, 100);
    // 250 energy per trip, 5-tick legs.
    spatial.set_construction_transport_cost(world, fixed_cost(5, 250));
    place_depot(&mut spatial, world, segment, 2, buffer);

    for _ in 0..2 {
        spatial.request_ghost_placement(
            world,
            segment,
            ConstructionSpec::FluidNode.into(),
            GlobalPosition::at_origin(0, 0),
        );
    }

    // The decider reads the charge settled at the previous boundary; the
    // fill adds 100/tick after it. Walk the exact schedule:
    //   tick 1..=3: boundary charge 0/100/200 < 250 → no dispatch.
    //   tick 4: boundary charge 300 ≥ 250 → ghost A dispatches
    //           (reserve 250; budget 50 < 250 holds ghost B).
    //   tick 5-6: budget 150/250-ε… boundary 400: 400−250=150 <250; no.
    //   tick 6: boundary 500: 500−250=250 ≥ 250 → ghost B dispatches.
    let mut dispatch_ticks: Vec<Ticks> = Vec::new();
    for _ in 0..6 {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        for (_, dt, _, _) in dispatches(&outs) {
            dispatch_ticks.push(dt);
        }
    }
    assert_eq!(dispatch_ticks, vec![3, 5], "gate + reservation schedule");

    // Ghost A arrives at dispatch+5 = tick 8 (the 9th tick call — six
    // ran above); the synchronous drain debits exactly its 250 stamp
    // post-run, leaving 9 fills − 250.
    for _ in 0..3 {
        spatial.tick(&mut universe); // ticks 6, 7, 8 (arrival A at 8)
    }
    assert_eq!(
        charge(&universe, segment, buffer.0),
        9 * 100 - 250,
        "arrival drained exactly the stamped 250"
    );
    spatial.take_construction_outputs();
}

// =========================================================================
// Option C turn-around + depot removal
// =========================================================================

/// Cancel-while-Outbound turns the drone around: the ghost row drops at
/// the cancel, but the pool slot frees only at the symmetric return tick —
/// observed by when the next queued ghost can dispatch.
#[test]
fn cancel_turn_around_frees_pool_at_landing() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    spatial.set_construction_transport_cost(world, fixed_cost(10, 0));
    place_depot(&mut spatial, world, segment, 1, NO_POWER);

    spatial.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    let dispatch_tick = universe.current_tick();
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    let (ghost, _, _, _) = dispatches(&outs)[0];

    // A second ghost queues behind the 1-drone pool.
    spatial.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );

    // Fly 4 more ticks (elapsed = 5 at the cancel), then cancel.
    for _ in 0..4 {
        spatial.tick(&mut universe);
    }
    spatial.take_construction_outputs();
    let cancel_tick = universe.current_tick();
    assert_eq!(cancel_tick, dispatch_tick + 5);
    let generation = spatial.ghost_row_status(ghost).unwrap().0;
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::CancelGhost {
            ghost: GhostIdRef::External {
                id: ghost,
                generation,
            },
        }],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert!(
        spatial.ghost_row_status(ghost).is_none(),
        "ghost row drops at the cancel"
    );

    // The drone retraces its 5 elapsed ticks: return = cancel + 5. The
    // waiting ghost dispatches exactly when the flight completes (the
    // advance frees the pool before the same tick's decider).
    let expected_redispatch = cancel_tick + 5;
    let mut second_dispatch: Option<Ticks> = None;
    for _ in 0..8 {
        spatial.tick(&mut universe);
        let outs = spatial.take_construction_outputs();
        if let Some((_, dt, _, _)) = dispatches(&outs).first() {
            second_dispatch = Some(*dt);
            break;
        }
    }
    assert_eq!(
        second_dispatch,
        Some(expected_redispatch),
        "pool frees at the turn-around landing, not at the cancel"
    );
}

/// Depot removal mid-flight drops the flight, requeues the live ghost back
/// to `Intent`, and stalls dispatch until a depot returns.
#[test]
fn depot_removal_requeues_in_flight_ghosts() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    spatial.set_construction_transport_cost(world, fixed_cost(10, 0));
    place_depot(&mut spatial, world, segment, 1, NO_POWER);

    spatial.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    spatial.tick(&mut universe);
    let outs = spatial.take_construction_outputs();
    let (ghost, _, _, _) = dispatches(&outs)[0];
    spatial.tick(&mut universe);
    spatial.take_construction_outputs();

    // Remove the depot mid-flight (wire op).
    let outcome = apply_wire_ghost_batch(
        &universe,
        &mut spatial,
        &(),
        world,
        vec![GhostOp::RemoveConstructionDepot],
    )
    .unwrap();
    assert!(outcome.operation_failures.is_empty());
    assert_eq!(
        spatial.ghost_row_status(ghost).map(|(_, s)| s),
        Some(GhostState::Intent),
        "the in-flight ghost requeues to Intent"
    );
    assert_eq!(
        spatial.construction().world_build_queue(world),
        &[ghost],
        "…and is back in the build queue"
    );

    // No depot ⇒ it just waits.
    for _ in 0..3 {
        spatial.tick(&mut universe);
        assert!(spatial.take_construction_outputs().dispatches.is_empty());
    }

    // A new depot picks it up again.
    place_depot(&mut spatial, world, segment, 1, NO_POWER);
    spatial.tick(&mut universe);
    assert_eq!(
        spatial.take_construction_outputs().dispatches.len(),
        1,
        "re-placed depot dispatches the requeued ghost"
    );
}

// =========================================================================
// Stamped energy + save/restore ledger rebuild
// =========================================================================

/// A mid-flight `SetConstructionTransportCost` cannot desync the trip: the
/// arrival drains the energy stamped at dispatch, not the new config's.
#[test]
fn mid_flight_cost_change_drains_the_stamp() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    let buffer = add_charging_buffer(&mut spatial, &mut universe, world, segment, 10_000, 100);
    spatial.set_construction_transport_cost(world, fixed_cost(5, 100));
    place_depot(&mut spatial, world, segment, 1, buffer);

    spatial.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );
    // tick 1: boundary charge 0 < 100 → no dispatch; tick 2: boundary 100
    // → dispatch (stamp 100), arrival at tick 1+5... walk it via events.
    let mut dispatch_tick = None;
    for _ in 0..3 {
        spatial.tick(&mut universe);
        if let Some((_, dt, _, _)) = dispatches(&spatial.take_construction_outputs()).first() {
            dispatch_tick = Some(*dt);
            break;
        }
    }
    let dispatch_tick = dispatch_tick.expect("dispatched within 3 ticks");

    // Mid-flight: jack the config up. The stamp must win at arrival.
    spatial.set_construction_transport_cost(world, fixed_cost(5, 9_999));

    let arrival_tick = dispatch_tick + 5;
    while universe.current_tick() <= arrival_tick {
        spatial.tick(&mut universe);
        spatial.take_construction_outputs();
    }
    let fills = universe.current_tick(); // rate 100 ⇒ fills × 100 total charged
    assert_eq!(
        charge(&universe, segment, buffer.0),
        (fills * 100 - 100).min(10_000),
        "the arrival drained the 100 stamped at dispatch, not the new 9,999"
    );
}

/// A save/restore mid-flight rebuilds the server power ledger from the
/// durable flights: the restored run stays byte-identical to the
/// uninterrupted one (the outstanding reservation still gates dispatch,
/// and the arrival drain applies exactly once).
#[test]
fn save_restore_mid_flight_rebuilds_ledger() {
    let mut spatial = SpatialSim::new();
    let (mut universe, world, segment) = build_universe_with_segment(&mut spatial);
    let buffer = add_charging_buffer(&mut spatial, &mut universe, world, segment, 10_000, 10);
    // 100 energy per trip, 12-tick legs, 2 drones: ghost B must wait for
    // charge ≥ reserved(100) + 100 = 200 (20 ticks at 10/tick) — a wide
    // window in which a lost reservation would dispatch B early.
    spatial.set_construction_transport_cost(world, fixed_cost(12, 100));
    place_depot(&mut spatial, world, segment, 2, buffer);
    for _ in 0..2 {
        spatial.request_ghost_placement(
            world,
            segment,
            ConstructionSpec::FluidNode.into(),
            GlobalPosition::at_origin(0, 0),
        );
    }

    // Run until ghost A is in flight (boundary charge ≥ 100 at tick 10).
    let mut dispatched = 0;
    while dispatched == 0 {
        spatial.tick(&mut universe);
        dispatched += dispatches(&spatial.take_construction_outputs()).len();
    }

    // Save mid-flight, restore into a parallel pair.
    let blob = spatial.to_save_bytes(&universe).unwrap();
    let (mut universe_b, mut spatial_b) = SpatialSim::from_save_bytes(&blob).unwrap();

    // Both runs proceed identically: same second-dispatch tick, same
    // charge trajectory, same composite hash every tick — the restored
    // ledger still carries ghost A's 100 reservation.
    for _ in 0..30 {
        spatial.tick(&mut universe);
        spatial_b.tick(&mut universe_b);
        let a = spatial.take_construction_outputs();
        let b = spatial_b.take_construction_outputs();
        assert_eq!(
            dispatches(&a),
            dispatches(&b),
            "identical dispatch schedule"
        );
        assert_eq!(
            charge(&universe, segment, buffer.0),
            charge(&universe_b, segment, buffer.0),
            "identical charge trajectory (drain applied exactly once)"
        );
        assert_eq!(
            spatial.state_hash(&universe),
            spatial_b.state_hash(&universe_b),
            "composite hash lockstep after restore"
        );
    }
}

// =========================================================================
// Server ⇄ mirror lockstep
// =========================================================================

/// A depot dispatch + flight + arrival drain converge server ⇄ mirror: the
/// mirror replays the broadcast events (placement, dispatch with the wire
/// `reserved_energy` stamp) and both peers apply the identical synchronous
/// arrival drain — per-world hashes match at every boundary.
#[test]
fn depot_dispatch_server_mirror_lockstep() {
    let mut server = SpatialSim::new();
    let (mut server_universe, world, segment) = build_universe_with_segment(&mut server);
    let server_buffer = add_charging_buffer(
        &mut server,
        &mut server_universe,
        world,
        segment,
        10_000,
        100,
    );

    let mut mirror = SpatialSim::new_client_mirror();
    let mut mirror_universe = Universe::new_client();
    let mirror_world = mirror_universe.add_world(WorldCoords::default());
    assert_eq!(mirror_world, world);
    let cfg = mirror_universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mirror_segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&mirror_universe, world);
    let mirror_segment_id = mirror
        .add_segment(&mut mirror_universe, world, mirror_segment)
        .unwrap();
    assert_eq!(mirror_segment_id, segment);
    let mirror_buffer = add_charging_buffer(
        &mut mirror,
        &mut mirror_universe,
        world,
        segment,
        10_000,
        100,
    );
    assert_eq!(mirror_buffer, server_buffer);

    // Identical replicated depot + config on both peers.
    let trip = fixed_cost(6, 150);
    server.set_construction_transport_cost(world, trip.clone());
    mirror.set_construction_transport_cost(world, trip);
    place_depot(&mut server, world, segment, 1, server_buffer);
    place_depot(&mut mirror, world, segment, 1, mirror_buffer);

    server.request_ghost_placement(
        world,
        segment,
        ConstructionSpec::FluidNode.into(),
        GlobalPosition::at_origin(0, 0),
    );

    // Drive both sims; replay the server's construction events onto the
    // mirror at its post-run ingest position (the production client shape).
    for _ in 0..20 {
        server.tick(&mut server_universe);
        mirror.tick(&mut mirror_universe);
        let outs = server.take_construction_outputs();
        for ev in outs.placements.iter().chain(outs.dispatches.iter()) {
            match ev {
                ConstructionEvent::GhostPlaced {
                    ghost_id,
                    world,
                    spec,
                    coords,
                    target_segment,
                } => mirror.mirror_apply_ghost_placed(
                    *ghost_id,
                    *world,
                    spec.as_ref().clone(),
                    *coords,
                    *target_segment,
                ),
                ConstructionEvent::GhostDispatched {
                    ghost_id,
                    world,
                    flight,
                    reserved_energy,
                    dispatch_tick,
                    arrival_tick,
                    return_tick,
                    ..
                } => mirror.mirror_apply_ghost_dispatched(
                    *ghost_id,
                    *world,
                    *flight,
                    *reserved_energy,
                    *dispatch_tick,
                    *arrival_tick,
                    *return_tick,
                ),
                other => panic!("unexpected event {other:?}"),
            }
        }
        assert_eq!(
            server.world_state_hash(&server_universe, world),
            mirror.world_state_hash(&mirror_universe, world),
            "per-world hash lockstep at tick {} (incl. the arrival drain)",
            server_universe.current_tick()
        );
    }
}
