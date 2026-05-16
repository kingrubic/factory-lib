//! Drone-seam parity scenarios.
//!
//! These exercise exactly the code paths Steps 1–5 rewrite (the drone
//! apply path: Dispatch/Pickup/Delivery/Return, demand-gen, capacity
//! rebroadcast, reservation clear, and the `apply_demand_expired`
//! disposition matrix) so any byte-identical-behavior divergence is caught
//! at the tick it happens.

use super::super::common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment, build_drone_supplier_segment,
};
use super::harness::{Trajectory, assert_or_record, record};

use factory_core::drone::messages::{
    DemandExpired, FlightDirection, FlightDisposition, FlightInfo,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::wake_trace;
use factory_core::world::{SegmentMutationBatch, Universe};
use factory_types::{
    DroneNetworkId, FlightId, GlobalPosition, ItemType, Power, RequestId, SegmentId, StationId,
    StationRef, StationSlotId, TransportMode, WorldCoords,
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
fn build_drone_universe(thread_count: usize) -> Universe {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let world = universe.add_world(WorldCoords::default());
    let cfg = TEST_CFG;
    // Register the unlimited slot-limit config at index 0 (TEST_CFG).
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);
    let (_node_b, power_net_b) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = universe.add_drone_network();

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
    universe.add_segment(world, supplier).unwrap();

    let demander_a = build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );
    universe.add_segment(world, demander_a).unwrap();

    let demander_b = build_drone_demander_segment(
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );
    universe.add_segment(world, demander_b).unwrap();

    universe
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn baseline_1s2d_sequential() {
    let traj = record(build_drone_universe(1), DRONE_TICK_COUNT, |_, _| {});
    assert_or_record("baseline_1s2d_seq", &traj);
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn baseline_1s2d_parallel4() {
    let traj = record(build_drone_universe(4), DRONE_TICK_COUNT, |_, _| {});
    assert_or_record("baseline_1s2d_par4", &traj);
}

/// Supplier (segment 0) + single demander (segment 1), one drone network.
fn build_supplier_demander_universe() -> Universe {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let cfg = TEST_CFG;
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = universe.add_drone_network();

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
    universe.add_segment(world, supplier).unwrap();

    let demander = build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );
    universe.add_segment(world, demander).unwrap();

    universe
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
    let traj = record(build_supplier_demander_universe(), 200, |u, _tick| {
        if removed {
            return;
        }
        let ct = u.current_tick();
        let mid_outbound = u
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
    let _ = universe.add_world(WorldCoords::default());
    universe.add_drone_network();
    let src = SegmentId::new(0, 0);
    let dst = SegmentId::new(1, 0);

    let mut state_traj = Vec::new();

    // OwnerKilledOutbound (idempotent re-apply).
    let f1 = sample_flight(FlightId(1), src, dst);
    universe.upsert_active_flight(f1);
    let oko = DemandExpired {
        request_id: f1.request_id,
        network_id: f1.network_id,
        flight_id: f1.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: 6,
    };
    universe.apply_demand_expired(&oko);
    state_traj.push(universe.state_hash());
    universe.apply_demand_expired(&oko);
    state_traj.push(universe.state_hash());

    // Converted.
    let f2 = sample_flight(FlightId(2), src, dst);
    universe.upsert_active_flight(f2);
    universe.apply_demand_expired(&DemandExpired {
        request_id: f2.request_id,
        network_id: f2.network_id,
        flight_id: f2.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::Converted {
            new_return_tick: 35,
        },
        apply_at_tick: 6,
    });
    state_traj.push(universe.state_hash());

    // OwnerKilledReturning.
    let f3 = sample_flight(FlightId(3), src, dst);
    universe.upsert_active_flight(f3);
    universe.apply_demand_expired(&DemandExpired {
        request_id: f3.request_id,
        network_id: f3.network_id,
        flight_id: f3.flight_id,
        demander_segment: dst,
        disposition: FlightDisposition::OwnerKilledReturning,
        apply_at_tick: 11,
    });
    state_traj.push(universe.state_hash());

    // AgedOut (no flight).
    universe.apply_demand_expired(&DemandExpired {
        request_id: RequestId::from_segment(dst, 9),
        network_id: DroneNetworkId(0),
        flight_id: FlightId::NONE,
        demander_segment: dst,
        disposition: FlightDisposition::AgedOut,
        apply_at_tick: 4,
    });
    state_traj.push(universe.state_hash());

    let traj = Trajectory {
        wake_traj: wake_trace::rolling_hash(),
        state_traj,
    };
    assert_or_record("disposition_apply_matrix", &traj);
}
