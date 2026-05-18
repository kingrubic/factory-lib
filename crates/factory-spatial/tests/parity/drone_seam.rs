//! Drone-seam parity scenarios.
//!
//! These exercise exactly the code paths Steps 1–5 rewrite (the drone
//! apply path: Dispatch/Pickup/Delivery/Return, demand-gen, capacity
//! rebroadcast, reservation clear, and the `apply_demand_expired`
//! disposition matrix) so any byte-identical-behavior divergence is caught
//! at the tick it happens.

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment,
    build_drone_push_supplier_segment, build_drone_supplier_segment,
    build_drone_zero_drone_demander_segment,
};
use super::harness::{Trajectory, assert_or_record, record};

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::wake_trace;
use factory_core::world::{SegmentMutationBatch, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DemandExpired, FlightDirection, FlightDisposition, FlightInfo};
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, ItemType, Power, RequestId, SegmentId, StationId, StationRef,
    StationSlotId, TransportMode,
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

    let supplier = build_drone_supplier_segment(
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );
    spatial.add_segment(&mut universe, world, supplier).unwrap();

    let demander_a = build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );
    spatial
        .add_segment(&mut universe, world, demander_a)
        .unwrap();

    let demander_b = build_drone_demander_segment(
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );
    spatial
        .add_segment(&mut universe, world, demander_b)
        .unwrap();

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

    let supplier = build_drone_supplier_segment(
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );
    spatial.add_segment(&mut universe, world, supplier).unwrap();

    let demander = build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );
    spatial.add_segment(&mut universe, world, demander).unwrap();

    (universe, spatial)
}

/// Removes the supplier station while a flight is mid-Outbound, driving the
/// mutation-driven network cleanup (`apply_commit_side_effects` →
/// `cleanup_drone_network_for_removed_station`, an `OwnerKilled*`
/// disposition + reservation release + cascade). This is the exact
/// cancellation/cleanup path Step 1 decomposes and Step 4 relocates;
/// `wake_traj` here pins the demander/owner wake behavior on cleanup.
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
            u.commit_segment_batch(SegmentId::new(0, 0), batch)
                .expect("supplier segment exists")
                .expect("supplier station removal commits");
            removed = true;
        }
    });
    assert_or_record("station_removal_mid_flight", &traj);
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

    let supplier = build_drone_push_supplier_segment(
        SegmentId::new(0, 0),
        sup_node,
        sup_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );
    spatial
        .add_segment(&mut universe, world_a, supplier)
        .unwrap();

    let demander = build_drone_zero_drone_demander_segment(
        SegmentId::new(1, 0),
        dem_net,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(80, 0),
        cfg,
    );
    spatial
        .add_segment(&mut universe, world_b, demander)
        .unwrap();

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
/// This pins, on the pre-Step-1 oracle, (a) the cross-world cleanup
/// ordering, (b) the `Converted` re-queue tick, and (c) the supplier
/// owner's `Return` wake when the re-queued event finally fires —
/// the exact behavior Step 1 decomposes (`apply_demand_expired` →
/// `CancelOp` with `reenqueue`) and Step 4 relocates. The Step-0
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
    }
}

/// Pins `apply_demand_expired` across all four `FlightDisposition` arms
/// (the function Step 1 decomposes into the cancel lane). No segments, so
/// this isolates the registry/status/sweep behavior into `state_traj`.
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
