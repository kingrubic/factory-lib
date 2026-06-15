//! The flight-aware pending-request deadline (message-loss sweep
//! stays silent for legitimately long flights) and the shared
//! `drone_pipeline_delay` ingress clamp.

use crate::common::{
    add_power_network_in, build_drone_demander_segment, build_drone_supplier_segment,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_spatial::policy::{
    DEMAND_REQUEST_SLACK, DEMAND_REQUEST_TIMEOUT, MAX_DRONE_PIPELINE_DELAY,
};
use factory_spatial::segment_spatial_state::{SchedulerApplyEvent, SchedulerEventKind};
use factory_spatial::transport_cost::TransportCostConfig;
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{
    PortId, PowerConsumerId, RequestId, SegmentId, SlotLimitConfigId, StationId, StationSlotId,
    tick_is_after,
};

/// Every `drone_pipeline_delay` ingress clamps to `1..=MAX_DRONE_PIPELINE_DELAY`:
/// construction (`with_pipeline_delay`), snapshot restore, and
/// universe-context restore.
#[test]
fn delay_clamps_at_construction_snapshot_and_context_ingress() {
    let mut universe = Universe::new_sequential();
    let _world = universe.add_world(WorldCoords::default());
    let spatial = SpatialSim::new();

    // Construction (restart-only config): floor and ceiling.
    assert_eq!(
        SpatialSim::with_pipeline_delay(0).drone_pipeline_delay(),
        1,
        "0 floors to 1"
    );
    assert_eq!(
        SpatialSim::with_pipeline_delay(MAX_DRONE_PIPELINE_DELAY).drone_pipeline_delay(),
        MAX_DRONE_PIPELINE_DELAY,
        "max passes through"
    );
    assert_eq!(
        SpatialSim::with_pipeline_delay(MAX_DRONE_PIPELINE_DELAY + 1).drone_pipeline_delay(),
        MAX_DRONE_PIPELINE_DELAY,
        "max+1 clamps to max"
    );

    // Snapshot restore: a wire/save-supplied over-max delay clamps.
    let mut snap = spatial.spatial_snapshot(&universe);
    snap.drone_pipeline_delay = MAX_DRONE_PIPELINE_DELAY + 150;
    let mut restored = SpatialSim::new();
    restored.apply_spatial_snapshot(snap);
    assert_eq!(
        restored.drone_pipeline_delay(),
        MAX_DRONE_PIPELINE_DELAY,
        "snapshot restore clamps over-max delay"
    );

    // Universe-context restore: same clamp.
    let mut ctx = spatial.spatial_universe_context(&universe);
    ctx.drone_pipeline_delay = MAX_DRONE_PIPELINE_DELAY + 150;
    let mut restored = SpatialSim::new();
    restored.apply_spatial_universe_context(ctx);
    assert_eq!(
        restored.drone_pipeline_delay(),
        MAX_DRONE_PIPELINE_DELAY,
        "context restore clamps over-max delay"
    );
}

/// `note_delivery_cleanup_enqueued`: a `DeliveryCleanup` enqueue extends
/// the matching pending entry's deadline to `tick + DEMAND_REQUEST_SLACK`,
/// never shortens it, and ignores non-cleanup event kinds.
#[test]
fn delivery_cleanup_extends_pending_deadline() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let mut spatial = SpatialSim::new();
    let seg_id = spatial
        .add_segment(
            &mut universe,
            world,
            factory_core::utils::builders::SegmentBuilder::new().build(),
        )
        .expect("add segment");

    let correlation = RequestId::new(0, 0, 7);
    let submitted = 100u32;
    let base_deadline = submitted.wrapping_add(DEMAND_REQUEST_TIMEOUT);
    let demander = PortId {
        station: StationId::new(0),
        slot: StationSlotId(0),
    };

    let state_mtx = spatial.segment_spatial(seg_id).expect("seeded");
    let mut state = state_mtx.lock().expect("spatial lock");
    state.pending_requests_mut().insert(
        correlation,
        factory_spatial::PendingRequest {
            station_id: demander.station,
            consumer_id: PowerConsumerId::NONE,
            submitted_at: submitted,
            deadline: base_deadline,
            slot_id: demander.slot,
            reserved_quantity: 5,
        },
    );

    // A delivery 400 ticks out (beyond the base timeout) extends.
    let delivery_tick = submitted + 400;
    let cleanup = SchedulerApplyEvent {
        correlation,
        kind: SchedulerEventKind::DeliveryCleanup { demander },
    };
    state.note_delivery_cleanup_enqueued(delivery_tick, &cleanup);
    let extended = state.pending_requests()[&correlation].deadline;
    assert_eq!(
        extended,
        delivery_tick.wrapping_add(DEMAND_REQUEST_SLACK),
        "deadline extends to delivery + slack"
    );
    assert!(tick_is_after(extended, base_deadline));

    // A second cleanup with an EARLIER tick must not shorten.
    state.note_delivery_cleanup_enqueued(submitted + 10, &cleanup);
    assert_eq!(
        state.pending_requests()[&correlation].deadline,
        extended,
        "extension never shortens"
    );

    // Non-cleanup kinds are ignored (no panic, no change) even with a
    // matching correlation.
    let dispatch = SchedulerApplyEvent {
        correlation,
        kind: SchedulerEventKind::Dispatch {
            owner: demander,
            station_generation: factory_types::StationGeneration::ZERO,
            mode: factory_types::TransportMode::Local,
        },
    };
    state.note_delivery_cleanup_enqueued(submitted + 5000, &dispatch);
    assert_eq!(state.pending_requests()[&correlation].deadline, extended);
}

/// End-to-end: a flight whose delivery lands AFTER
/// `submitted_at + DEMAND_REQUEST_TIMEOUT` (static travel 300 >
/// 256) must NOT trip the message-loss sweep's `debug_assert!` —
/// the flight-commit deadline extension keeps the entry alive until
/// `DeliveryCleanup` clears it. If that extension is lost, this
/// scenario panics any debug build at ~256 ticks after demand
/// submission — that's the pin.
#[test]
fn long_flight_outlives_base_timeout_without_sweep_panic() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = SlotLimitConfigId(0);
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Travel time dominated by static ticks: 300 > DEMAND_REQUEST_TIMEOUT.
    let slow = TransportCostConfig {
        local_static_ticks: 300,
        ..TransportCostConfig::default_config()
    };
    let slow_id = spatial.add_transport_cost_config(slow);
    let net = spatial.add_drone_network_with_config(slow_id);

    let (supplier_node, supplier_net) = add_power_network_in(&mut universe, world, 5_000);
    let (_d_node, demander_net) = add_power_network_in(&mut universe, world, 5_000);

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        supplier_node,
        supplier_net,
        net,
        1,
        GlobalPosition::at_origin(0, 0),
        50,
        cfg,
    );
    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        demander_net,
        net,
        1,
        GlobalPosition::at_origin(10, 0),
        cfg,
    );

    // Run well past submitted + DEMAND_REQUEST_TIMEOUT + travel. The
    // debug-build sweep panics if any pending entry passes its
    // deadline; the extension must keep the long flight's entry alive
    // until DeliveryCleanup clears it.
    let demander_seg = SegmentId::new(1, 0);
    let mut saw_pending = false;
    for _ in 0..(DEMAND_REQUEST_TIMEOUT + 400) {
        let _ = spatial.tick(&mut universe);
        if !saw_pending {
            let arc = spatial
                .segment_spatial(demander_seg)
                .expect("spatial entry");
            saw_pending = !arc.lock().expect("lock").pending_requests().is_empty();
        }
    }
    assert!(
        saw_pending,
        "scenario must produce a pending request for the extension to be exercised"
    );
    // Delivery completed: the demander's pending set is clear again
    // (DeliveryCleanup fired — not the sweep, which would have panicked).
    let arc = spatial
        .segment_spatial(demander_seg)
        .expect("spatial entry");
    let remaining = arc.lock().expect("lock").pending_requests().len();
    assert_eq!(
        remaining, 0,
        "DeliveryCleanup cleared the long flight's pending entry"
    );
}
