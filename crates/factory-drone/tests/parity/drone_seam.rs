//! Drone-seam parity scenarios.
//!
//! These exercise the drone apply path (Dispatch/Pickup/Delivery/Return,
//! demand-gen, capacity rebroadcast, reservation clear, and the
//! `apply_demand_expired` disposition matrix) so any
//! byte-identical-behavior divergence is caught at the tick it happens.

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment,
    build_drone_demander_segment_with_drones, build_drone_push_supplier_segment,
    build_drone_supplier_segment, build_drone_zero_drone_demander_segment,
};
use super::harness::{Trajectory, assert_or_record, record};

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::wake_trace;
use factory_core::world::mutation::StationSpec;
use factory_core::world::{ConstructionSpec, SegmentMutationBatch, Universe};
use factory_drone::SpatialSim;
use factory_drone::{
    ConstructionDepot, ConstructionDronePool, DemandExpired, FlightDirection, FlightDisposition,
    FlightInfo, GhostSpec, TransportCostConfig,
};
use factory_spatial::DroneModeConfig;
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, Power, PowerBufferGeneration, PowerBufferId, RequestId,
    ScheduledMutationHandle, SegmentId, StationId, StationRef, StationSlotId, Ticks, TransportMode,
    WorldId,
};

const ITEM: ItemType = 1;
const SUPPLIER_GEN_POWER: Power = 500;
const DEMANDER_GEN_POWER: Power = 500;
const SUPPLIER_INITIAL_ITEMS: u16 = 50;
const DRONE_TICK_COUNT: u32 = 500;

/// Rebuilds the proven 1-supplier : 2-demander single-drone-network
/// topology from `tests/world/determinism.rs::build_drone_universe`, using
/// only public `tests/common` builders. Exercises the full drone apply
/// path across three power networks and three segments.
fn build_drone_universe(thread_count: usize) -> (Universe, SpatialSim) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = TEST_CFG;
    // Register the unlimited slot-limit config at index 0 (TEST_CFG).
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);
    let (_node_b, power_net_b) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );

    (universe, spatial)
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn baseline_1s2d_sequential() {
    let (u, s) = build_drone_universe(1);
    let traj = record(u, s, DRONE_TICK_COUNT, |_, _, _| {});
    assert_or_record("baseline_1s2d_seq", &traj);
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn baseline_1s2d_parallel4() {
    let (u, s) = build_drone_universe(4);
    let traj = record(u, s, DRONE_TICK_COUNT, |_, _, _| {});
    assert_or_record("baseline_1s2d_par4", &traj);
}

/// Supplier (segment 0) + single demander (segment 1), one drone network.
fn build_supplier_demander_universe() -> (Universe, SpatialSim) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = TEST_CFG;
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );

    (universe, spatial)
}

/// Removes the supplier station while a flight is mid-Outbound, driving the
/// mutation-driven network cleanup (`apply_commit_side_effects` →
/// `cleanup_drone_network_for_removed_station`, an `OwnerKilled*`
/// disposition + reservation release + cascade). `wake_traj` here
/// pins the demander/owner wake behavior on cleanup.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn station_removal_mid_flight() {
    let mut removed = false;
    let (u, s) = build_supplier_demander_universe();
    let traj = record(u, s, 200, |u, s, _tick| {
        if removed {
            return;
        }
        let ct = u.current_tick();
        let mid_outbound = s
            .active_flights()
            .any(|af| ct > af.flight.dispatch_tick && ct < af.flight.dst_arrival_tick);
        if mid_outbound {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_station(StationId::new(0));
            s.commit_segment_batch_paired(u, SegmentId::new(0, 0), batch)
                .expect("supplier segment exists")
                .expect("supplier station removal commits");
            removed = true;
        }
    });
    assert_or_record("station_removal_mid_flight", &traj);
}

/// A supplier-slot retype scheduled mid-flight, exercising the withdraw-bounce
/// backstop with no drone-scheduler lock across the withdraw horizon
/// `[A − D, A]`. At `apply_at` (`A`) the supplier slot is re-typed
/// ITEM→OTHER_ITEM through the scheduled commit path, while drone flights are in
/// transit. Flights route freely through the window, and a flight whose withdraw
/// lands on the re-typed slot BOUNCES — the backstop releases the reservation,
/// skips the type-blind removal, and sweeps the paired deposit, conserving cargo
/// without a phantom. This golden pins that lock-free trajectory. Both execution
/// modes record identical state (the determinism the sort-before-react in
/// `react_to_withdraw_bounces` preserves).
fn run_reconfig_mid_flight(thread_count: usize, golden: &str) {
    // A different item so the post-retype supplier no longer matches the
    // ITEM demanders — routing stops cleanly after the retype.
    const OTHER_ITEM: ItemType = ITEM + 1;
    const RECONFIG_AT: Ticks = 60;
    // The retype lands a few ticks after RECONFIG_AT (the schedule-accept→apply
    // lead).
    const DELAY: Ticks = 4;
    let apply_at = RECONFIG_AT + DELAY;
    let supplier_seg = SegmentId::new(0, 0);
    let mut applied = false;

    let (u, s) = build_drone_universe(thread_count);
    let traj = record(u, s, DRONE_TICK_COUNT, |u, s, _tick| {
        let ct = u.current_tick();
        if ct == apply_at && !applied {
            // The scheduled mutation applies at A. Retype A→B through the
            // scheduled commit path (the core op-gate accepts a scheduled
            // retype; there is no drone-scheduler gate).
            let mut batch = SegmentMutationBatch::new();
            batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(OTHER_ITEM));
            s.commit_segment_batch_paired_scheduled(u, supplier_seg, batch)
                .expect("supplier segment exists")
                .expect("scheduled retype commits");
            applied = true;
        }
    });
    // The retype must have applied — a degenerate golden (window never reached)
    // would silently pass.
    assert!(applied, "scheduled retype was never applied");
    assert_or_record(golden, &traj);
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn reconfig_mid_flight_sequential() {
    run_reconfig_mid_flight(1, "reconfig_mid_flight_seq");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn reconfig_mid_flight_parallel4() {
    run_reconfig_mid_flight(4, "reconfig_mid_flight_par4");
}

/// Two-world cross-world PUSH topology: world A holds the PUSH-enabled
/// supplier (owner = `src`), world B holds the zero-drone demander
/// (`dst`). One drone network spans both. Mirrors
/// `tests/drone/world_removal_cascade.rs`'s construction (distance 80,
/// supplier 2 drones, 50 staged items) so a single deterministic
/// mid-Outbound PUSH flight exists by ~tick 60.
fn build_cross_world_push_universe() -> (Universe, SpatialSim, factory_types::WorldId) {
    const X_POWER: Power = 5_000;
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let cfg = TEST_CFG;

    let world_a = universe.add_world(WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::new(1, 0, 0));

    let (sup_node, sup_net) = add_power_network_in(&mut universe, world_a, X_POWER);
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world_b, X_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world_a,
        SegmentId::new(0, 0),
        sup_node,
        sup_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    build_drone_zero_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world_b,
        SegmentId::new(1, 0),
        dem_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(80, 0),
        cfg,
    );

    (universe, spatial, world_b)
}

/// Cross-world PUSH world-removal cascade — the `Converted` disposition
/// path plus cross-world cleanup. Removing the demander's world B
/// mid-Outbound converts the in-flight trip (rather than killing it):
/// `cascade_drone_state_for_removed_world` emits a tick-stamped
/// `Converted { new_return_tick }` `DemandExpired`, which
/// `apply_demand_expired` later resolves into a swept Pickup/Delivery/
/// Return + a re-queued `Return` on the **surviving** supplier segment.
///
/// This pins (a) the cross-world cleanup ordering, (b) the
/// `Converted` re-queue tick, and (c) the supplier owner's `Return`
/// wake when the re-queued event finally fires
/// (`apply_demand_expired` → `SpatialSim::cancel`, whose `Converted`
/// arm re-queues a `Return` scheduler event). The
/// `disposition_apply_matrix` scenario cannot cover this (no segments,
/// `active_flights` not hashed, no real cascade).
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn cross_world_cascade_converted() {
    let (universe, spatial, world_b) = build_cross_world_push_universe();
    let mut cascaded = false;
    let traj = record(universe, spatial, 200, |u, s, _tick| {
        if cascaded {
            return;
        }
        let ct = u.current_tick();
        let mid_outbound = s
            .active_flights()
            .any(|af| ct > af.flight.dispatch_tick && ct < af.flight.dst_arrival_tick);
        if mid_outbound {
            // Production `UniverseOp::RemoveWorld` apply order: cascade
            // the drone state first (emits the tick-stamped Converted
            // cleanup into the buffer), then drop the world cache.
            s.cascade_drone_state_for_removed_world(u, world_b);
            s.remove_world_cache(u, world_b);
            cascaded = true;
        }
    });
    assert!(
        cascaded,
        "cross_world_cascade_converted never observed a mid-Outbound \
         flight within 200 ticks — scenario degenerate, golden would be \
         meaningless"
    );
    assert_or_record("cross_world_cascade_converted", &traj);
}

fn sample_flight(flight_id: FlightId, src_seg: SegmentId, dst_seg: SegmentId) -> FlightInfo {
    FlightInfo {
        flight_id,
        request_id: RequestId::from_segment(dst_seg, flight_id.0),
        network_id: DroneNetworkId(0),
        src: StationRef {
            segment: src_seg,
            local: StationId::new(0),
        },
        dst: StationRef {
            segment: dst_seg,
            local: StationId::new(0),
        },
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 1,
        quantity: 10,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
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

/// Pins `apply_demand_expired` across all four `FlightDisposition` arms
/// (the synchronous-ingress composer feeding the cancel lane). No
/// segments, so this isolates the registry/status/sweep behavior into
/// `state_traj`.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn disposition_apply_matrix() {
    wake_trace::reset();
    wake_trace::set_current_tick(0);

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_world(WorldCoords::default());
    spatial.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let mut state_traj = Vec::new();

    // OwnerKilledOutbound (idempotent re-apply).
    let f1 = sample_flight(FlightId(1), src, dst);
    spatial.upsert_active_flight(f1);
    let oko = DemandExpired {
        request_id: f1.request_id,
        network_id: f1.network_id,
        flight_id: f1.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 6,
    };
    spatial.apply_demand_expired(&universe, &oko);
    state_traj.push(spatial.state_hash(&universe));
    spatial.apply_demand_expired(&universe, &oko);
    state_traj.push(spatial.state_hash(&universe));

    // Converted.
    let f2 = sample_flight(FlightId(2), src, dst);
    spatial.upsert_active_flight(f2);
    spatial.apply_demand_expired(
        &universe,
        &DemandExpired {
            request_id: f2.request_id,
            network_id: f2.network_id,
            flight_id: f2.flight_id,
            demander_segment: dst,
            disposition: FlightDisposition::Converted {
                new_return_tick: 35,
            },
            apply_at_tick: 6,
        },
    );
    state_traj.push(spatial.state_hash(&universe));

    // OwnerKilledReturning.
    let f3 = sample_flight(FlightId(3), src, dst);
    spatial.upsert_active_flight(f3);
    spatial.apply_demand_expired(
        &universe,
        &DemandExpired {
            request_id: f3.request_id,
            network_id: f3.network_id,
            flight_id: f3.flight_id,
            demander_segment: dst,
            disposition: FlightDisposition::OwnerKilledReturning,
            apply_at_tick: 11,
        },
    );
    state_traj.push(spatial.state_hash(&universe));

    // AgedOut (no flight).
    spatial.apply_demand_expired(
        &universe,
        &DemandExpired {
            request_id: RequestId::from_segment(dst, 9),
            network_id: DroneNetworkId(0),
            flight_id: FlightId::NONE,
            demander_segment: dst,
            disposition: FlightDisposition::AgedOut,
            apply_at_tick: 4,
        },
    );
    state_traj.push(spatial.state_hash(&universe));

    let traj = Trajectory {
        wake_traj: wake_trace::rolling_hash(),
        state_traj,
    };
    assert_or_record("disposition_apply_matrix", &traj);
}

const SATURATED_TICK_COUNT: u32 = 400;

/// One non-push supplier (segment 0) + one **single-drone** demander
/// (segment 1), one drone network, one world. With a single drone and one
/// demand slot the demander reaches 0 free drones the instant its drone
/// dispatches, so the sustained refill/drain drive below pushes it into the
/// `skip_for_pull_recovery` regime — the regime the seed-once
/// goldens above never reach.
fn build_pull_recovery_universe(thread_count: usize) -> (Universe, SpatialSim) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        TEST_CFG,
    );

    build_drone_demander_segment_with_drones(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        1,
        TEST_CFG,
    );

    (universe, spatial)
}

/// Drives the single-drone demander into sustained saturation: refill the
/// supplier slot and drain the demander slot every 32 ticks, so demand
/// stays actionable while the one drone is out (0 free). Records the
/// `(state_traj, wake_traj)` and asserts the run was non-degenerate (the
/// drone actually went out at least once, i.e. the skip regime was
/// reached). `thread_count` selects the execution mode; `golden` names the
/// per-mode golden.
fn run_saturated_pull_recovery(thread_count: usize, golden: &str) {
    let (u, s) = build_pull_recovery_universe(thread_count);
    let mut saturated = false;
    let traj = record(u, s, SATURATED_TICK_COUNT, |u, s, tick| {
        // Observed before the tick: with one drone, an active flight means
        // the demander is at 0 free drones.
        if s.active_flights().count() >= 1 {
            saturated = true;
        }
        if tick % 32 == 0 {
            let mut b = SegmentMutationBatch::new();
            b.station_slot_add_items(StationId::new(0), StationSlotId(0), 80);
            s.commit_segment_batch_paired(u, SegmentId::new(0, 0), b)
                .expect("supplier segment present")
                .expect("supplier refill commits");
            let mut b = SegmentMutationBatch::new();
            b.station_slot_remove_items(StationId::new(0), StationSlotId(0), 40);
            s.commit_segment_batch_paired(u, SegmentId::new(1, 0), b)
                .expect("demander segment present")
                .expect("demander drain commits");
        }
    });
    assert!(
        saturated,
        "saturated_pull_recovery never drove the demander to 0 free drones \
         within {SATURATED_TICK_COUNT} ticks — scenario degenerate, the \
         skip_for_pull_recovery branch was never exercised",
    );
    assert_or_record(golden, &traj);
}

/// Construction-ghost placement parity. Places a server-origin
/// ghost in the supplier segment at tick 5 (on top of the live 1s2d drone
/// topology) with **no construction depot**, so the ghost stays `Intent` in
/// the build queue (no depot ⇒ no dispatch). The construction
/// decider runs sequentially in `pre_core` and the ghost row / build queue are
/// inert to the parallel core wave, so the seq and par4 trajectories must match
/// byte-for-byte — this pins that the construction state does not perturb
/// parallel determinism, plus the `GhostArrays` rkyv layout. The build / flight
/// lifecycle is covered by `ghost_capacity_build` (capacity > 0).
fn run_ghost_place_build(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let mut placed = false;
    let traj = record(u, s, 40, |_u, s, tick| {
        if tick == 5 && !placed {
            s.request_ghost_placement(
                WorldId(0),
                SegmentId::new(0, 0),
                ConstructionSpec::FluidNode.into(),
                GlobalPosition::at_origin(0, 0),
            );
            placed = true;
        }
    });
    assert!(placed, "ghost placement request was never issued");
    // Non-degenerate: the ghost is actually stored + queued.
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window",);
    assert_or_record(golden, &traj);
}

/// Zero-energy, fixed-10-tick construction depot placed via the trusted
/// direct seams (`world` 0, anchored to the supplier segment, at the origin —
/// the same coords the ghost scenarios build at, so every trip is a 10-tick
/// leg). The config pins the legacy fixed build-travel timing (the removed
/// `CONSTRUCTION_BUILD_TICKS = 10`) these scenarios' timelines were recorded
/// against; zero energy means the dispatch power gate passes with no real
/// power buffer (`PowerBufferId::NONE`). Construction dispatch requires
/// a per-world depot — scenarios that never place one keep their ghosts
/// `Intent` (exactly like the old zero-capacity pool).
fn place_zero_cost_depot(s: &mut SpatialSim, total: u16) {
    s.set_construction_transport_cost(
        WorldId(0),
        TransportCostConfig {
            local_static_energy: 0,
            local_energy_per_distance: 0,
            local_static_ticks: 10,
            local_distance_per_tick: 0,
            global_static_energy: 0,
            global_energy_per_distance: 0,
            global_static_ticks: 10,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        },
    );
    assert!(
        s.place_construction_depot(
            WorldId(0),
            ConstructionDepot {
                segment: SegmentId::new(0, 0),
                coords: GlobalPosition::at_origin(0, 0),
                pool: ConstructionDronePool {
                    total,
                    in_flight: 0,
                },
                power_buffer: PowerBufferId::NONE,
                power_buffer_generation: PowerBufferGeneration::ZERO,
                material_station: ConstructionDepot::NO_MATERIAL_STATION,
                material_station_generation: 0,
            },
        ),
        "world 0 already had a construction depot"
    );
}

/// Capacity-limited construction-drone flight parity. Places a **1-drone**
/// depot (zero-cost, fixed-10-tick travel config) and places **two**
/// server-origin ghosts at tick 5, so the build staggers across dispatch
/// waves: the first ghost flies immediately (arrival = dispatch + 10,
/// return = arrival + 10 under the test config), and only when its drone
/// **returns** to the depot does the second ghost dispatch. Exercises the
/// full both-peers advance
/// (Outbound→Returning at arrival, completion + pool-free at return) plus the
/// server-only pool-limited dispatch. All of it is sequential `pre_core` work
/// inert to the parallel core wave, so seq and par4 must match byte-for-byte.
///
/// The bare oracle has no server bridge, so no born-config `Add` is scheduled and
/// the ghosts are never torn down — they stay `Construction` (a returned flight's
/// freed slot may be reused by the next dispatch, leaving the first ghost's
/// `Construction { flight }` aliasing a later flight; harmless + identical on both
/// peers). The end-to-end bridge + teardown is the `factory-server`
/// `construction_wire` suite's job.
fn run_ghost_capacity_build(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let mut placed = false;
    let traj = record(u, s, 50, |_u, s, tick| {
        if tick == 0 {
            place_zero_cost_depot(s, 1);
        }
        if tick == 5 && !placed {
            for _ in 0..2 {
                s.request_ghost_placement(
                    WorldId(0),
                    SegmentId::new(0, 0),
                    ConstructionSpec::FluidNode.into(),
                    GlobalPosition::at_origin(0, 0),
                );
            }
            placed = true;
        }
    });
    assert!(placed, "ghost placement requests were never issued");
    assert_eq!(traj.state_traj.len(), 50, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential capacity-limited construction-drone flight parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_capacity_build_sequential() {
    run_ghost_capacity_build(1, "ghost_capacity_build_seq");
}

/// Parallel-4 capacity-limited construction-drone flight parity:
/// the dispatch + flight-advance run in `pre_core` while the core wave runs in
/// parallel; pins that the build/flight state stays deterministic under
/// multi-threaded execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_capacity_build_parallel4() {
    run_ghost_capacity_build(4, "ghost_capacity_build_par4");
}

/// Sequential construction-ghost placement parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_place_build_sequential() {
    run_ghost_place_build(1, "ghost_place_build_seq");
}

/// Parallel-4 construction-ghost placement parity: the
/// construction decider runs in `pre_core` while the core wave runs in
/// parallel; this pins that the ghost state stays deterministic under
/// multi-threaded execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_place_build_parallel4() {
    run_ghost_place_build(4, "ghost_place_build_par4");
}

/// The construction-material bill lifecycle parity (GH #192 P1b): a
/// bill-carrying ghost dispatches from a material-linked depot, its first
/// pickup **bounces** on a scheduled slot retype (abort react: flight
/// turn-around + `Intent` fallback), the slot is fixed and the ghost
/// re-dispatches, the pickup debits the kit, and a mid-flight cancel
/// deposits the full bill back at the recall's return tick. Pins the
/// post-wave material step (hashed request-id counter advance +
/// `reserved_outgoing` + pickup enqueues), the correlation-sorted abort
/// react, the cancel sweep / aboard-gate, and the deposit-back wakes —
/// `wake_traj` is the oracle the material-station wakes ride. All the
/// construction-side work is sequential `pre_core`/`post_core` state, so
/// seq and par4 must match byte-for-byte.
fn run_ghost_material_bounce_cancel(thread_count: usize, golden: &str) {
    const MAT: ItemType = 4242;
    let (mut u, mut s) = build_drone_universe(thread_count);
    let seg = SegmentId::new(0, 0);
    // The depot's material station (station 1 on the supplier segment):
    // typed MAT demand slot, stocked 20, logistics-inert (min_batch >
    // headroom suppresses demand-gen so the drone network never touches it).
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_station(StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(MAT, 200).with_min_batch_size(200)],
            TEST_CFG,
        ),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: DroneNetworkId(0),
        local_drones: DroneModeConfig::default(),
        global_drones: DroneModeConfig::default(),
    });
    batch.station_slot_add_items(pending, StationSlotId(0), 20);
    s.commit_segment_batch_paired(&mut u, seg, batch)
        .expect("supplier segment present")
        .expect("material station add commits");
    let station = StationId::new(1);
    // A 5-tick-travel zero-energy depot linked to it.
    s.set_construction_transport_cost(
        WorldId(0),
        TransportCostConfig {
            local_static_energy: 0,
            local_energy_per_distance: 0,
            local_static_ticks: 5,
            local_distance_per_tick: 0,
            global_static_energy: 0,
            global_energy_per_distance: 0,
            global_static_ticks: 5,
            global_distance_per_tick: 0,
            max_drone_capacity: 0,
        },
    );
    assert!(s.place_construction_depot(
        WorldId(0),
        ConstructionDepot {
            segment: seg,
            coords: GlobalPosition::at_origin(0, 0),
            pool: ConstructionDronePool {
                total: 1,
                in_flight: 0,
            },
            power_buffer: PowerBufferId::NONE,
            power_buffer_generation: PowerBufferGeneration::ZERO,
            material_station: StationRef::new(seg, station),
            material_station_generation: 0,
        },
    ));

    let mat_stock = |u: &Universe| -> u16 {
        u.segment_arc(seg)
            .unwrap()
            .lock()
            .unwrap()
            .port_state()
            .station_arrays()
            .station_slots(station)
            .map(|sl| sl.item_count_unchecked(0))
            .unwrap_or(0)
    };
    let retype = |u: &mut Universe, s: &mut SpatialSim, item: ItemType| {
        let mut b = SegmentMutationBatch::new();
        b.set_station_slot_item_type(station, StationSlotId(0), Some(item));
        s.commit_segment_batch_paired_scheduled(u, seg, b)
            .expect("supplier segment present")
            .expect("retype commits");
    };

    let ghost = factory_drone::GhostId::from_segment(seg, 0);
    let mut bounced_and_requeued = false;
    let mut kit_debited = false;
    let mut restored = false;
    let traj = record(u, s, 24, |u, s, tick| {
        match tick {
            // t5: place the bill ghost — dispatch t5, pickup t6.
            5 => s.request_ghost_placement(
                WorldId(0),
                seg,
                GhostSpec::with_materials(ConstructionSpec::FluidNode, vec![(MAT, 4)]),
                GlobalPosition::at_origin(0, 0),
            ),
            // t6 (pre-tick of the pickup): retype MAT away — the pickup
            // bounces at t6's wave head, the abort react flips + requeues.
            6 => retype(u, s, MAT + 1),
            // t8: fix the slot; the requeued ghost re-dispatches at t8's
            // decider (the aborted drone landed at t7), pickup t9.
            8 => retype(u, s, MAT),
            // t11: cancel mid-flight (Outbound: arrival is t13); the kit is
            // aboard, so the full bill deposits back at the recall's return
            // (t11 + elapsed 3 = t14).
            11 => {
                let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                    u,
                    s,
                    &(),
                    WorldId(0),
                    vec![factory_drone::mutation::GhostOp::CancelGhost {
                        ghost: factory_drone::mutation::GhostIdRef::External {
                            id: ghost,
                            generation: 0,
                        },
                    }],
                )
                .expect("world present at apply time");
                assert!(
                    outcome.operation_failures.is_empty(),
                    "cancel-while-Outbound applies"
                );
            }
            _ => {}
        }
        // Observed before each tick (post-boundary state of tick - 1).
        if tick == 8 {
            bounced_and_requeued = s
                .construction()
                .world_build_queue(WorldId(0))
                .contains(&ghost)
                && mat_stock(u) == 20;
        }
        if tick == 11 {
            kit_debited = mat_stock(u) == 16;
        }
        if tick == 16 {
            restored = mat_stock(u) == 20;
        }
    });
    assert!(
        bounced_and_requeued,
        "the retyped pickup never bounced back to Intent with the stock intact"
    );
    assert!(
        kit_debited,
        "the re-dispatched pickup never debited the kit"
    );
    assert!(restored, "the cancelled kit never deposited back");
    assert_eq!(traj.state_traj.len(), 24, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential construction-material bounce/cancel parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_material_bounce_cancel_sequential() {
    run_ghost_material_bounce_cancel(1, "ghost_material_bounce_cancel_seq");
}

/// Parallel-4 construction-material bounce/cancel parity: the post-wave
/// material step + the correlation-sorted abort react run against the
/// parallel core wave; pins that the P1b machinery stays deterministic
/// under multi-threaded execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_material_bounce_cancel_par4() {
    run_ghost_material_bounce_cancel(4, "ghost_material_bounce_cancel_par4");
}

/// Client-origin construction-ghost placement + fixed-timer parity. Unlike
/// [`run_ghost_place_build`] (which drives the server-origin
/// decider via `request_ghost_placement`), this applies the ghost through the
/// **shared wire apply** `apply_wire_ghost_batch` in the pre-tick slot — the
/// path both server and every client run at a scheduled placement's
/// `apply_at_tick`. The placement is a deterministic pre-tick push that
/// precedes the parallel core wave, so the seq and par4 trajectories must match
/// byte-for-byte. This pins that the *client-origin* apply path (not just the
/// decider) is parallel-deterministic and lays down the identical `GhostArrays`
/// row / build-queue / `wake_at_tick` as the decider would.
fn run_ghost_client_place_build(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let mut placed = false;
    let traj = record(u, s, 40, |u, s, tick| {
        if tick == 5 && !placed {
            let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(), // no cross-batch refs in this scenario
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment: SegmentId::new(0, 0),
                    coords: GlobalPosition::at_origin(0, 0),
                }],
            )
            .expect("world present at apply time");
            assert_eq!(
                outcome.id_mappings.placements.len(),
                1,
                "the client-origin placement allocated one ghost"
            );
            placed = true;
        }
    });
    assert!(placed, "client-origin ghost placement was never applied");
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential client-origin construction-ghost placement parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_client_place_build_sequential() {
    run_ghost_client_place_build(1, "ghost_client_place_build_seq");
}

/// Parallel-4 client-origin construction-ghost placement parity:
/// the shared wire apply runs in the pre-tick slot while the core wave runs in
/// parallel; pins that the client-origin placement path stays deterministic
/// under multi-threaded execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_client_place_build_parallel4() {
    run_ghost_client_place_build(4, "ghost_client_place_build_par4");
}

/// Client-origin `ConfigureGhost` parity: place a ghost, then
/// whole-spec-replace it through the **shared wire apply** `apply_wire_ghost_batch`
/// — both ops run in the pre-tick slot that precedes the parallel core wave, so
/// the seq and par4 trajectories must match byte-for-byte. Pins that the
/// config-class apply path (External ref validation, the `Intent` lockout read,
/// the `specs`-column replace) is parallel-deterministic. The parity harness
/// drives `SpatialSim` directly (no server bridge), so the ghost stays `Intent`
/// and the configure applies cleanly.
fn run_ghost_configure(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let segment = SegmentId::new(0, 0);
    let mut placed = false;
    let mut configured = false;
    let traj = record(u, s, 40, |u, s, tick| {
        if tick == 5 && !placed {
            factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(), // no cross-batch refs in this scenario
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment,
                    coords: GlobalPosition::at_origin(0, 0),
                }],
            )
            .expect("world present at apply time");
            placed = true;
        }
        if tick == 7 && !configured {
            let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(), // no cross-batch refs in this scenario
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::ConfigureGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: factory_drone::GhostId::from_segment(segment, 0),
                        generation: 0,
                    },
                    spec: Box::new(ConstructionSpec::PassiveFluidSource { rate: 5 }.into()),
                }],
            )
            .expect("world present at apply time");
            assert!(
                outcome.operation_failures.is_empty(),
                "the Intent ghost is configurable"
            );
            configured = true;
        }
    });
    assert!(placed && configured, "place + configure both applied");
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential client-origin `ConfigureGhost` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_configure_sequential() {
    run_ghost_configure(1, "ghost_configure_seq");
}

/// Parallel-4 client-origin `ConfigureGhost` parity: the shared
/// wire apply runs in the pre-tick slot while the core wave runs in parallel;
/// pins that the configure path stays deterministic under multi-threaded
/// execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_configure_parallel4() {
    run_ghost_configure(4, "ghost_configure_par4");
}

/// Client-origin cross-batch `ConfigureGhost` parity: place a
/// ghost, then reconfigure it via a `GhostIdRef::PendingInScheduled` ref that the
/// spatial-tier resolver rewrites to `External` (against a hand-built mappings
/// lookup, standing in for the server handle index / client mirror) before the
/// `specs`-column replace. The resolver is a pure pre-pass and the apply runs in
/// the pre-tick slot, so seq and par4 must match byte-for-byte.
fn run_ghost_cross_batch_configure(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let segment = SegmentId::new(0, 0);
    let place_handle = ScheduledMutationHandle::new(0, 1);
    let mut placed = false;
    let mut configured = false;
    let traj = record(u, s, 40, |u, s, tick| {
        if tick == 5 && !placed {
            factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(),
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment,
                    coords: GlobalPosition::at_origin(0, 0),
                }],
            )
            .expect("world present at apply time");
            placed = true;
        }
        if tick == 7 && !configured {
            // The mappings a participant would hold for `place_handle` (the place
            // allocated ghost slot 0, generation 0 on `segment`).
            let mut lookup = std::collections::HashMap::new();
            lookup.insert(
                place_handle,
                factory_drone::mutation::GhostIdMappings {
                    placements: vec![(0, factory_drone::GhostId::from_segment(segment, 0), 0)],
                },
            );
            let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &lookup,
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::ConfigureGhost {
                    ghost: factory_drone::mutation::GhostIdRef::PendingInScheduled {
                        handle: place_handle,
                        op_index: 0,
                    },
                    spec: Box::new(ConstructionSpec::PassiveFluidSource { rate: 5 }.into()),
                }],
            )
            .expect("world present at apply time");
            assert!(
                outcome.operation_failures.is_empty(),
                "the cross-batch ref resolved + configured"
            );
            configured = true;
        }
    });
    assert!(
        placed && configured,
        "place + cross-batch configure both applied"
    );
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential client-origin cross-batch `ConfigureGhost` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cross_batch_configure_sequential() {
    run_ghost_cross_batch_configure(1, "ghost_cross_batch_configure_seq");
}

/// Parallel-4 client-origin cross-batch `ConfigureGhost` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cross_batch_configure_parallel4() {
    run_ghost_cross_batch_configure(4, "ghost_cross_batch_configure_par4");
}

/// Client-origin `CancelGhost` parity: place a ghost, then drop it
/// via the shared wire apply `apply_wire_ghost_batch` (External ref, while
/// `Intent`). Both ops run in the pre-tick slot that precedes the parallel core
/// wave, so seq and par4 must match byte-for-byte. Pins the clean Intent
/// teardown (row + build-queue drop) is parallel-deterministic.
fn run_ghost_cancel(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let segment = SegmentId::new(0, 0);
    let mut placed = false;
    let mut cancelled = false;
    let traj = record(u, s, 40, |u, s, tick| {
        if tick == 5 && !placed {
            factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(),
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment,
                    coords: GlobalPosition::at_origin(0, 0),
                }],
            )
            .expect("world present at apply time");
            placed = true;
        }
        if tick == 7 && !cancelled {
            let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(),
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::CancelGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: factory_drone::GhostId::from_segment(segment, 0),
                        generation: 0,
                    },
                }],
            )
            .expect("world present at apply time");
            assert!(
                outcome.operation_failures.is_empty(),
                "the Intent ghost cancelled cleanly"
            );
            cancelled = true;
        }
    });
    assert!(placed && cancelled, "place + cancel both applied");
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential client-origin `CancelGhost` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cancel_sequential() {
    run_ghost_cancel(1, "ghost_cancel_seq");
}

/// Parallel-4 client-origin `CancelGhost` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cancel_parallel4() {
    run_ghost_cancel(4, "ghost_cancel_par4");
}

/// Client-origin cancel-while-Outbound = turn-around parity. Places a
/// 1-drone depot (zero-cost, fixed-10-tick travel config) and places a ghost
/// via the shared wire apply at tick 5, so the decider dispatches it the same
/// tick (its flight is `Outbound`, arrival = 5 + 10 = 15). At tick 7 — while
/// the flight is still en route — a `CancelGhost` **turns the drone around**
/// (the Option C recall): the ghost row + build-queue entry drop at the
/// cancel (no entity built), the flight flips `Returning` with `return_tick
/// = 7 + (7 − 5) = 9`, and the pool slot frees at that landing — NOT at the
/// cancel itself. All of it is sequential `pre_core` / pre-tick work inert to
/// the parallel core wave, so seq and par4 must match byte-for-byte; this
/// pins that the turn-around (the relaxed Outbound predicate + the row
/// teardown + the deferred pool-free) is parallel-deterministic.
fn run_ghost_cancel_outbound(thread_count: usize, golden: &str) {
    let (u, s) = build_drone_universe(thread_count);
    let segment = SegmentId::new(0, 0);
    let mut placed = false;
    let mut cancelled = false;
    let traj = record(u, s, 40, |u, s, tick| {
        if tick == 0 {
            place_zero_cost_depot(s, 1);
        }
        if tick == 5 && !placed {
            factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(),
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment,
                    coords: GlobalPosition::at_origin(0, 0),
                }],
            )
            .expect("world present at apply time");
            placed = true;
        }
        if tick == 7 && !cancelled {
            // The ghost dispatched at tick 5 (1-drone depot); its flight is
            // still Outbound (arrival is at tick 15), so the cancel turns it
            // around cleanly.
            let outcome = factory_drone::mutation::apply_wire_ghost_batch(
                u,
                s,
                &(),
                WorldId(0),
                vec![factory_drone::mutation::GhostOp::CancelGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: factory_drone::GhostId::from_segment(segment, 0),
                        generation: 0,
                    },
                }],
            )
            .expect("world present at apply time");
            assert!(
                outcome.operation_failures.is_empty(),
                "the Outbound ghost's cancel applied cleanly (turn-around)"
            );
            cancelled = true;
        }
        // Option C non-degeneracy pins (scenario shape, not the golden): the
        // pool has NOT freed right after the cancel — the turned-around
        // flight lands at tick 9 — and HAS freed once it lands.
        if tick == 8 {
            let depot = s.construction_depot(WorldId(0)).expect("depot placed");
            assert_eq!(
                depot.pool.in_flight, 1,
                "the pool frees at the turn-around landing (tick 9), not at the cancel"
            );
        }
        if tick == 10 {
            let depot = s.construction_depot(WorldId(0)).expect("depot placed");
            assert_eq!(
                depot.pool.in_flight, 0,
                "the turned-around flight landed at tick 9 and freed the pool"
            );
        }
    });
    assert!(
        placed && cancelled,
        "place + cancel-while-Outbound both applied"
    );
    assert_eq!(traj.state_traj.len(), 40, "scenario ran the full window");
    assert_or_record(golden, &traj);
}

/// Sequential client-origin cancel-while-Outbound recall parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cancel_outbound_sequential() {
    run_ghost_cancel_outbound(1, "ghost_cancel_outbound_seq");
}

/// Parallel-4 client-origin cancel-while-Outbound recall parity:
/// the dispatch, flight-advance, and recall run in `pre_core` / the pre-tick slot
/// while the core wave runs in parallel; pins that the recall stays deterministic
/// under multi-threaded execution.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn ghost_cancel_outbound_parallel4() {
    run_ghost_cancel_outbound(4, "ghost_cancel_outbound_par4");
}

/// Sequential saturated `skip_for_pull_recovery` parity.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn saturated_pull_recovery_sequential() {
    run_saturated_pull_recovery(1, "saturated_pull_recovery_seq");
}

/// Parallel-4 saturated `skip_for_pull_recovery` parity: the
/// demand-gen skip runs in the parallel per-segment pass, so this pins its
/// determinism under multi-threaded execution too.
#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn saturated_pull_recovery_parallel4() {
    run_saturated_pull_recovery(4, "saturated_pull_recovery_par4");
}
