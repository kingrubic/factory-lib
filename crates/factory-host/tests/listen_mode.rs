//! Targeted listen-host integration tests.
//!
//! Validate the listen-host loopback: a `ListenHost` exposes a
//! `tick(Vec<LocalClientRequest>) -> Vec<LocalClientEvent>` boundary,
//! routes every request through the authoritative server pipeline under
//! the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, and translates the
//! resulting server outputs into events addressed to the in-process
//! local client. Server-originated structural commits reach the client
//! cache layer via the bitmap-driven sync wired through `ListenHost::tick`.

use factory_client::SlotLimitConfig;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::port::{SlotBankConfig, SlotConfig};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::utils::TombstonedArrays;
use factory_client::factory_core::world::{FactorySpec, mutation::SlotBankSpec, segment::Segment};
use factory_client::factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_client::factory_types::{
    DroneNetworkId, FactoryId, ItemType, PowerBufferGeneration, PowerBufferId, PowerBufferRef,
    PowerNodeId, PowerNodeRef, PowerRole, SegmentId, SlotBankId, SlotId, SlotLimitConfigId,
    TransportMode, WorldId,
};
use factory_drone::DroneCountChange;
use factory_drone::mutation::{SpatialSegmentMutationRequest, SpatialSegmentOp, StationWireRef};
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_protocol::mutation::{SegmentMutationRequest, SegmentOp, UniverseOp};
use factory_protocol::power_topology::{
    PassiveGeneratorIdRef, PowerNodeIdRef, PowerTopologyOp, WorldMutationRequest,
};

fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    )
}

/// Submits a `LocalClientRequest::Mutation` that adds a factory, advances
/// to the apply tick, and asserts the new factory is visible in the shared
/// universe AND the client's factory cache observes it via the
/// bitmap-driven render-cache sync wired through `ListenHost::tick`.
/// This is the central correctness claim of the listen-host loopback:
/// server-originated commits must flow into the client cache layer
/// without the embedder having to drive cache sync explicitly.
#[test]
fn listen_mode_server_mutation_routes_into_client_caches() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(WorldId(0), empty_segment()).unwrap();

    // Pre-observe factory id 0 so the factory cache is primed. This is how
    // the client opts in to cache tracking for a particular factory; we
    // want to verify the CACHE (not just universe state) reflects server-side
    // mutations.
    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);

    // Submit an AddFactory mutation through the loopback. Routes through
    // the authoritative server pipeline under the reserved local-client
    // handle, scheduled at `apply_at_tick = current + min_apply_latency = 3`
    // (the lead-time floor for the default `ListenHost::new`).
    let request = SegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SegmentOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
    };
    let events = listen.tick(vec![LocalClientRequest::Mutation(request)]);

    // The first tick accepts (SegmentMutationAccepted from
    // `BroadcastSegmentMutationScheduled`) and schedules for
    // `apply_at_tick = current + min_apply_latency = 3`, but does NOT yet
    // apply: `execute_tick_impl` only drains pending whose key equals
    // `current + 1`, which is 1 on this tick.
    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationAccepted { request_id: 1, .. }
        )),
        "expected SegmentMutationAccepted{{request_id=1}} event, got {events:?}"
    );
    assert!(
        !events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 1
        )),
        "mutation must not apply on the submission tick (apply_at_tick=3), got {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::TickCompleted { .. }))
    );

    // Tick 2: drain key is current+1 = 2 < apply_at_tick = 3, still not applied.
    let events2 = listen.tick(vec![]);
    assert!(
        !events2.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 1
        )),
        "mutation must not apply at tick 2 (apply_at_tick=3), got {events2:?}"
    );

    // Tick 3: drain key is current+1 = 3 == apply_at_tick, so the mutation
    // applies inside this tick (SegmentMutationApplied from `SendTick`).
    let events3 = listen.tick(vec![]);
    assert!(
        events3.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 1
        )),
        "expected SegmentMutationApplied event with request_id=1, got {events3:?}"
    );

    // Universe state reflects the mutation.
    let segment_arc = listen.universe().segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();
    assert_eq!(
        segment.factory_count(),
        1,
        "listen-host tick must have applied the scheduled mutation"
    );
    drop(segment);

    // Factory cache still observes factory 0 — proving the bitmap-driven
    // render-cache sync kept the client cache layer coherent through
    // the loopback alone.
    let factory_cache = listen.services().factory_cache(segment_id).unwrap();
    assert!(
        factory_cache.is_observed(FactoryId::new(0)),
        "factory cache should still observe factory 0 after the loopback \
         mutation (sync should not have pruned the pre-observed entry)"
    );
}

/// Runs the listen-host for many ticks with interleaved mutations
/// submitted via `LocalClientRequest::Mutation`, and asserts the final
/// universe state matches expectations. Under `--features sanity-check`
/// the internal segment invariant checks also fire each tick.
#[test]
fn listen_mode_many_ticks_with_interleaved_mutations() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(WorldId(0), empty_segment()).unwrap();

    // Submit one add-factory mutation up front.
    let request = SegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SegmentOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
    };
    listen.tick(vec![LocalClientRequest::Mutation(request)]);

    // Run 100 ticks. Every 25th tick submit another add-factory so the
    // sink routes multiple commits through client-side cache sync over
    // the run.
    for tick in 1..100u32 {
        let inputs = if tick.is_multiple_of(25) {
            vec![LocalClientRequest::Mutation(SegmentMutationRequest {
                request_id: tick as u64 + 10,
                segment_id,
                operations: vec![SegmentOp::AddFactory {
                    spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
                }],
            })]
        } else {
            vec![]
        };
        listen.tick(inputs);
    }

    // 1 initial (accepted tick 0, applied tick 3 — the min_apply_latency
    // floor) + 3 interleaved (submitted tick 25/50/75, applied 28/53/78)
    // = 4 total factories after 100 ticks.
    let segment_arc = listen.universe().segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();
    assert_eq!(
        segment.factory_count(),
        4,
        "expected 1 initial + 3 interleaved factories"
    );
    drop(segment);

    assert_eq!(listen.current_tick(), 100);
}

/// Server-origin schedule → tick → SegmentMutationApplied round-trip via
/// `ServerSubsystem::schedule_server_mutation`. Confirms:
/// (a) `schedule_server_mutation` with a delay of 3 lands `apply_at_tick = current + 3`
/// (b) the local client sees no `SegmentMutationAccepted` (server-origin has no originator)
/// (c) `tick()` at apply_at_tick fires `SegmentMutationApplied` via the normal path
/// (d) factory count reflects the mutation in the shared universe
#[test]
fn listen_mode_schedule_server_mutation_roundtrip_fires_applied() {
    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(WorldId(0), empty_segment()).unwrap();

    let start = listen.current_tick();
    let (handle, schedule_events) = listen
        .schedule_server_mutation(
            WorldId(0),
            segment_id,
            vec![SegmentOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            3,
        )
        .unwrap();

    // Server-origin schedule emits no SegmentMutationAccepted at the listen-host
    // boundary — the caller already has the handle.
    assert_eq!(handle.0, 0);
    assert!(
        !schedule_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SegmentMutationAccepted { .. })),
        "server-origin schedule must not emit SegmentMutationAccepted, got {schedule_events:?}"
    );

    // Tick once at `start`: effective_floor=3 → apply_at_tick=start+3. Drain at
    // `current+1` only hits on tick(start+2 → start+3). So tick 1 applies nothing.
    let events1 = listen.tick(vec![]);
    assert!(
        !events1
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SegmentMutationApplied(_))),
        "mutation must not apply at tick {}, got {events1:?}",
        listen.current_tick()
    );
    // Factory count still 0 after tick 1.
    {
        let seg = listen.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        assert_eq!(seg.factory_count(), 0);
    }

    // Tick 2: drain at current+1 = start+2 < apply_at_tick = start+3, so the
    // mutation still does not apply.
    let events2 = listen.tick(vec![]);
    assert!(
        !events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SegmentMutationApplied(_))),
        "mutation must not apply at tick {}, got {events2:?}",
        listen.current_tick()
    );
    // Factory count still 0 after tick 2.
    {
        let seg = listen.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        assert_eq!(seg.factory_count(), 0);
    }

    // Tick 3: `apply_pending_mutations_impl` drains at current+1 = start+3,
    // applies, fires SegmentMutationApplied.
    let events3 = listen.tick(vec![]);
    assert!(
        events3
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SegmentMutationApplied(_))),
        "mutation must apply at tick {}, got {events3:?}",
        listen.current_tick()
    );
    // Factory count now 1.
    {
        let seg = listen.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        assert_eq!(seg.factory_count(), 1);
    }

    assert_eq!(listen.current_tick(), start + 3);
}

/// Server-origin universe-tier config op through the listen-host
/// `schedule_server_universe_mutation` forwarder: a `SetSlotLimitConfig`
/// raise schedules, lands at `apply_at_tick`, and the shared registry reads
/// back the raised value. Exercises the D6 host forwarder + the shared
/// `apply_universe_op` body in listen mode.
#[test]
fn listen_mode_schedule_server_universe_mutation_config_op_applies() {
    let mut listen = ListenHost::with_min_apply_latency(3);
    // Boot: seed a slot-limit config at default 10.
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::new(10));

    let (_handle, _events) = listen
        .schedule_server_universe_mutation(
            UniverseOp::SetSlotLimitConfig {
                id: cfg,
                config: SlotLimitConfig::new(64),
            },
            3,
        )
        .unwrap();

    // Lead-in ticks: not applied yet.
    listen.tick(vec![]);
    listen.tick(vec![]);
    assert_eq!(
        listen
            .universe()
            .slot_limit_config(cfg)
            .unwrap()
            .default_limit(),
        10,
        "config unchanged during the lead-in"
    );

    // Apply tick: the raise lands, registry reads back 64.
    listen.tick(vec![]);
    assert_eq!(
        listen
            .universe()
            .slot_limit_config(cfg)
            .unwrap()
            .default_limit(),
        64,
        "raise applied at apply_at_tick"
    );
}

/// listen-mode smoke: the payload-free `AddWorldSegment` topology op
/// through the `schedule_server_universe_mutation` forwarder applies in
/// shared memory, mints a read-after-apply `SegmentId`, and the local client
/// (subscribed to the world) can then submit a gameplay mutation against the
/// new segment — ownership passes.
#[test]
fn listen_mode_add_world_segment_wire_op_applies_and_local_client_can_mutate() {
    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Boot: a direct segment subscribes the local client to WorldId(0).
    let _boot_seg = listen.add_segment(WorldId(0), empty_segment()).unwrap();
    let seg_count_before = listen.universe().segment_count();
    // Monotonic cursor → the AddWorldSegment mint's index is `next_segment`.
    let minted = SegmentId::new(listen.universe().next_segment() as u16, 0);

    // Schedule the topology op through the forwarder (the path).
    let (_handle, _events) = listen
        .schedule_server_universe_mutation(
            UniverseOp::AddWorldSegment {
                world_id: WorldId(0),
            },
            3,
        )
        .unwrap();

    // Lead-in ticks: not applied yet.
    listen.tick(vec![]);
    listen.tick(vec![]);
    assert_eq!(
        listen.universe().segment_count(),
        seg_count_before,
        "segment not minted during the lead-in"
    );

    // Apply tick: the empty segment shell is minted, id readable after apply.
    listen.tick(vec![]);
    assert_eq!(listen.universe().segment_count(), seg_count_before + 1);
    assert_eq!(
        listen.universe().world_for_segment(minted),
        Some(WorldId(0)),
        "minted segment lives in WorldId(0)"
    );

    // The local client (subscribed to WorldId(0) via the boot segment) can
    // mutate the wire-minted segment: ownership passes → the request is
    // ACCEPTED rather than rejected.
    let request = SegmentMutationRequest {
        request_id: 7,
        segment_id: minted,
        operations: vec![SegmentOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
    };
    let events = listen.tick(vec![LocalClientRequest::Mutation(request)]);
    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationAccepted { request_id: 7, .. }
        )),
        "gameplay mutation against the wire-minted segment must pass ownership \
         (accepted), got {events:?}"
    );
    assert!(
        !events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationRejected { request_id: 7, .. }
        )),
        "the mutation must not be ownership-rejected, got {events:?}"
    );
}

/// listen-mode: spatial-tier universe-scoped ops
/// (`SpatialUniverseOp`) through the `schedule_server_spatial_universe_mutation`
/// forwarder apply once in shared memory (the broadcast is swallowed by the
/// translator — no double-apply), and the minted ids are read-after-apply.
/// Exercises the `ListenHost` forwarder + the shared `apply_spatial_universe_op`
/// body in listen mode.
#[test]
fn listen_mode_spatial_universe_ops_apply_read_after_apply() {
    use factory_client::factory_types::TransportCostConfigId;
    use factory_drone::TransportCostConfig;
    use factory_drone::mutation::SpatialUniverseOp;

    let mut listen = ListenHost::with_min_apply_latency(3);
    // Boot fixture: one drone network (id 0) + default config (id 0).
    let net0 = listen.spatial_mut().add_drone_network();
    assert_eq!(net0, DroneNetworkId(0));
    assert_eq!(listen.spatial().transport_cost_registry().len(), 1);

    // A distinct config so the replace is observable.
    let cfg = TransportCostConfig {
        local_static_ticks: 4242,
        ..Default::default()
    };

    // Phase 1: AddTransportCostConfig → mints config id 1 (read-after-apply).
    let (_h, _e) = listen
        .schedule_server_spatial_universe_mutation(
            SpatialUniverseOp::AddTransportCostConfig {
                config: cfg.clone(),
            },
            3,
        )
        .expect("schedule AddTransportCostConfig");
    listen.tick(vec![]);
    listen.tick(vec![]);
    assert_eq!(
        listen.spatial().transport_cost_registry().len(),
        1,
        "not applied during the lead-in"
    );
    listen.tick(vec![]);
    assert_eq!(
        listen.spatial().transport_cost_registry().len(),
        2,
        "AddTransportCostConfig applied once at apply_at_tick (no double-apply)"
    );
    assert_eq!(
        listen
            .spatial()
            .transport_cost_registry()
            .try_get(TransportCostConfigId(1)),
        Some(&cfg),
    );

    // Phase 2: AddDroneNetwork{config 1} → mints network id 1 now that config 1
    // exists (the read-after-apply discipline).
    let (_h, _e) = listen
        .schedule_server_spatial_universe_mutation(
            SpatialUniverseOp::AddDroneNetwork {
                transport_cost_config_id: TransportCostConfigId(1),
            },
            3,
        )
        .expect("schedule AddDroneNetwork");
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert_eq!(listen.spatial().drone_network_count(), 2);
    assert_eq!(
        listen.spatial().drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(1)),
    );

    // Phase 3: SetDroneNetworkTransportCostConfig{network 1, gen 0, config 0}
    // switches network 1's config (through the wire-ABA generation gate).
    let (_h, _e) = listen
        .schedule_server_spatial_universe_mutation(
            SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                network_id: DroneNetworkId(1),
                generation: 0,
                config_id: TransportCostConfigId(0),
            },
            3,
        )
        .expect("schedule SetDroneNetworkTransportCostConfig");
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert_eq!(
        listen.spatial().drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(0)),
    );

    // Phase 4: RemoveDroneNetwork{network 1, gen 0} → applies once in shared
    // memory; then AddDroneNetwork re-mints the freed id 1 with a bumped
    // generation (read-after-apply, no double-apply through the swallowed
    // broadcast).
    let (_h, _e) = listen
        .schedule_server_spatial_universe_mutation(
            SpatialUniverseOp::RemoveDroneNetwork {
                network_id: DroneNetworkId(1),
                generation: 0,
            },
            3,
        )
        .expect("schedule RemoveDroneNetwork");
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert_eq!(
        listen.spatial().drone_network_count(),
        1,
        "RemoveDroneNetwork applied once (no double-apply)",
    );
    assert_eq!(
        listen.spatial().drone_network_config_id(DroneNetworkId(1)),
        None
    );

    let (_h, _e) = listen
        .schedule_server_spatial_universe_mutation(
            SpatialUniverseOp::AddDroneNetwork {
                transport_cost_config_id: TransportCostConfigId(0),
            },
            3,
        )
        .expect("schedule AddDroneNetwork");
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert_eq!(listen.spatial().drone_network_count(), 2);
    assert_eq!(
        listen.spatial().drone_network_generations().get(1).copied(),
        Some(1),
        "the reused slot's generation bumped to 1 (the wire-ABA gate)",
    );

    // Schedule-time validation still guards the forwarder: a stale network ref
    // is rejected before it hits the wire (the exact `ScheduleError` variant is
    // asserted in the server-side test). Network 1 is now generation 1.
    assert!(
        listen
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::RemoveDroneNetwork {
                    network_id: DroneNetworkId(1),
                    generation: 9,
                },
                3,
            )
            .is_err(),
        "stale generation rejected at schedule time"
    );
}

/// Server-origin schedule then cancel before apply: the pending entry is
/// removed from the server queue, a `Cancelled` event fires, and
/// ticking past the original `apply_at_tick` does NOT emit `SegmentMutationApplied`.
#[test]
fn listen_mode_cancel_scheduled_prevents_apply() {
    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(WorldId(0), empty_segment()).unwrap();

    // cancel_at_tick = current_tick + effective_floor() must
    // be strictly less than apply_at_tick. With effective_floor = 3,
    // schedule with delay 5 so the apply tick (= 5) lands strictly
    // after the cancel tick (= 3). delay = floor would land
    // cancel_at_tick == apply_at_tick == 3 and surface as
    // CancelError::TooLate.
    let (handle, _) = listen
        .schedule_server_mutation(
            WorldId(0),
            segment_id,
            vec![SegmentOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            5,
        )
        .unwrap();

    // Cancel before apply.
    let cancel_events = listen.cancel_scheduled(handle).unwrap();
    assert!(
        cancel_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::Cancelled { handle: h, .. } if *h == handle
        )),
        "expected Cancelled event, got {cancel_events:?}"
    );

    // Tick past the original apply window — nothing applies.
    for _ in 0..5 {
        let events = listen.tick(vec![]);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, LocalClientEvent::SegmentMutationApplied(_))),
            "cancelled mutation must not apply, got {events:?}"
        );
    }

    // Factory count still 0.
    let seg = listen.universe().segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert_eq!(seg.factory_count(), 0);
}

/// Liveness sanity: run the listen-host for well past
/// `LIVENESS_TIMEOUT_TICKS` (480) without submitting any requests. The
/// in-process local client is auto-stamped live by `ListenHost::tick`,
/// so the server's hard liveness timeout must never fire on it. No
/// synthetic clients are registered — this is the pure loopback path.
#[test]
fn listen_mode_local_client_stays_live_across_long_run() {
    let mut listen = ListenHost::new();
    listen.add_segment(WorldId(0), empty_segment()).unwrap();

    // 1500 ticks > 2 × LIVENESS_TIMEOUT_TICKS.
    for _ in 0..1500 {
        listen.tick(vec![]);
    }

    assert_eq!(listen.current_tick(), 1500);
    // The local client must still be registered on the server side.
    assert_eq!(
        listen.server().client_count(),
        1,
        "in-process local client must still be registered after 1500 ticks — \
         ListenHost::tick stamps its liveness every tick"
    );
}

/// the listen-host decompile-observability arm. A compiled segment
/// reverts to interpreted when a non-exempt scheduled mutation applies (the
/// server's coarse decompile hook fires inside `force_tick`, BEFORE
/// `prepare_sync_bitmaps`), and the reason surfaces as a
/// `LocalClientEvent::SegmentDecompiled` on the applying tick. This
/// non-vacuously exercises the ordering-hazard handling: the per-segment
/// decompile log survives the prepare-clear and is drained after the
/// authoritative tick. Compiled mode here has no wire op, so the compile is
/// driven by reaching into the shared universe directly.
#[test]
fn listen_mode_compiled_segment_decompile_surfaces_event() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_client::factory_core::world::DecompileReason;

    const PRODUCT: ItemType = 3;
    const CYCLE: u16 = 5;

    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Minimal compile-eligible topology: one unpowered source pushing PRODUCT
    // to a roomy storage. Build against the HOST's registry (not
    // `SegmentBuilder::build`'s private one) so `cfg` validates identically at
    // build time and when the authoritative tick runs the segment.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PRODUCT, 1, CYCLE))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_registry(listen.universe().slot_limit_registry());
    let segment_id = listen.add_segment(WorldId(0), segment).unwrap();

    // Prime the source to mid-cycle over the authoritative loopback, then
    // compile via the sanctioned scheduled op. (A raw `Segment::compile` on
    // a universe-resident segment would bypass the commit choke point that
    // feeds the compiled-segment index, and the decompile-event drain
    // visits only indexed segments — production compiles always ride a
    // commit.) The prime count keeps the op's apply tick off the source's
    // 5-tick cycle boundary, as compile readiness requires.
    for _ in 0..18 {
        listen.tick(vec![]);
    }
    listen
        .schedule_server_mutation(
            WorldId(0),
            segment_id,
            vec![SegmentOp::CompileSegment { sticky: false }],
            3,
        )
        .unwrap();
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    {
        let arc = listen.segment(segment_id).unwrap();
        assert!(
            arc.lock().unwrap().is_compiled(),
            "the scheduled CompileSegment op must compile the primed segment"
        );
    }

    // Schedule a non-exempt AddFactory. The server's coarse hook decompiles
    // the segment when it applies.
    listen
        .schedule_server_mutation(
            WorldId(0),
            segment_id,
            vec![SegmentOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            3,
        )
        .unwrap();

    // Tick past the apply window, collecting every event.
    let mut all_events = Vec::new();
    for _ in 0..6 {
        all_events.extend(listen.tick(vec![]));
    }

    assert!(
        all_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentDecompiled {
                segment,
                reason: DecompileReason::TopologyChanged,
            } if *segment == segment_id
        )),
        "the mutation-triggered decompile must surface as a listen-host \
         SegmentDecompiled event, got {all_events:?}"
    );

    // The segment is interpreted again after the decompile.
    let arc = listen.segment(segment_id).unwrap();
    assert!(!arc.lock().unwrap().is_compiled());
}

/// the listen-host arm of the lockstep compile trigger. Drives
/// compile AND decompile through the **wire op** (`SegmentOp::CompileSegment` /
/// `DecompileSegment`) submitted as a normal client mutation, rather than
/// reaching into the universe (as the test above had to before the wire op
/// existed). Asserts the segment compiles at the op's apply tick and that a
/// wire-driven `DecompileSegment` surfaces as
/// `LocalClientEvent::SegmentDecompiled { UserRequested }` — the one-shot D2
/// feedback loop reaching the single-player embedder end-to-end.
#[test]
fn listen_mode_compile_and_decompile_via_wire_op() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_client::factory_core::world::DecompileReason;

    const PRODUCT: ItemType = 3;
    // A long cycle keeps the executed source comfortably mid-cycle across the
    // whole (~20-tick) window — it never completes, so readiness never lapses
    // and the storage never fills. Compiled mode needs only mid-cycle, not
    // completions (conservation across completions is T1's job).
    const CYCLE: u16 = 200;

    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PRODUCT, 1, CYCLE))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_registry(listen.universe().slot_limit_registry());
    let segment_id = listen.add_segment(WorldId(0), segment).unwrap();

    // Prime the source off tick-0 (un-primed factories are ineligible), then
    // submit the compile as a client wire op. Apply latency is 3, so it lands
    // 3 ticks after submission — with a 200-tick cycle the source is still
    // mid-cycle then.
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SegmentOp::CompileSegment { sticky: false }],
    })]);
    // Tick through the apply window.
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert!(
        listen
            .segment(segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled(),
        "the CompileSegment wire op must compile the segment at its apply tick"
    );

    // Now decompile via the wire op and confirm it surfaces UserRequested.
    listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
        request_id: 2,
        segment_id,
        operations: vec![SegmentOp::DecompileSegment],
    })]);
    let mut all_events = Vec::new();
    for _ in 0..4 {
        all_events.extend(listen.tick(vec![]));
    }
    assert!(
        all_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentDecompiled {
                segment,
                reason: DecompileReason::UserRequested,
            } if *segment == segment_id
        )),
        "the DecompileSegment wire op must surface as a listen-host \
         SegmentDecompiled(UserRequested) event, got {all_events:?}"
    );
    assert!(
        !listen
            .segment(segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled(),
        "the segment is interpreted again after the wire-driven decompile"
    );
}

/// the listen-host arm of the lockstep FLUID compile trigger. Mirrors
/// `listen_mode_compile_and_decompile_via_wire_op` but the compiled segment is
/// a source-funded WATER converter, so the frozen state both peers keep in
/// lockstep now includes the fluid networks, buffer rows, and the delivery
/// counter (all rkyv-archived on `Segment`). Drives compile AND decompile
/// through the wire ops and asserts the decompile surfaces as
/// `LocalClientEvent::SegmentDecompiled { UserRequested }` — the fluid freeze +
/// counter rebase reaching the single-player embedder end-to-end.
#[test]
fn listen_mode_compile_and_decompile_fluid_via_wire_op() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_client::factory_core::world::DecompileReason;
    use factory_client::factory_types::{FactoryRef, FluidType};

    const WATER: FluidType = 70;
    const STEAM: FluidType = 71;

    let mut listen = ListenHost::with_min_apply_latency(3);
    let _cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    // A closed loop of two pure-fluid converters (WATER → STEAM and
    // STEAM → WATER, `P == C == 20` on both networks). Both converters cycle
    // — a fluid-out converter drives its own cycle — so the demand the
    // effective-demand law counts is real, and both classify intermediate
    // (isolated graph nodes, D4). No executed factory whose mid-cycle phase
    // must align with the apply tick, so it compiles robustly.
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::processor(vec![], vec![], 5)
                .with_fluid_input(WATER, 100, 5000)
                .with_fluid_output(STEAM, 100, 5000),
        )
        .factory(
            FactoryBuilder::processor(vec![], vec![], 5)
                .with_fluid_input(STEAM, 100, 5000)
                .with_fluid_output(WATER, 100, 5000),
        )
        .build_with_registry(listen.universe().slot_limit_registry());
    let segment_id = listen.add_segment(WorldId(0), segment).unwrap();
    let converter = FactoryRef::new(segment_id, FactoryId::new(0));
    let back_converter = FactoryRef::new(segment_id, FactoryId::new(1));

    // Wire both networks through the production fluid API, then pre-fill the
    // pools so the loop bootstraps (each converter needs a full `vpc` in its
    // buffer before its first cycle).
    let (water_node, water_net) = listen.add_fluid_node(segment_id).unwrap();
    let _tank = listen.add_tank(water_node, 10_000).unwrap();
    listen
        .connect_fluid_input(converter, 0, water_node)
        .unwrap();
    listen
        .connect_fluid_output(back_converter, 0, water_node)
        .unwrap();

    let (steam_node, steam_net) = listen.add_fluid_node(segment_id).unwrap();
    let _steam_tank = listen.add_tank(steam_node, 10_000).unwrap();
    listen
        .connect_fluid_input(back_converter, 0, steam_node)
        .unwrap();
    listen
        .connect_fluid_output(converter, 0, steam_node)
        .unwrap();

    let universe = listen.client_mut().host_mut().universe_mut();
    universe.add_fluid_to_pool(water_net, 5_000).unwrap();
    universe.add_fluid_to_pool(steam_net, 5_000).unwrap();

    // Prime so the network reaches full satisfaction, then compile via wire.
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SegmentOp::CompileSegment { sticky: false }],
    })]);
    for _ in 0..4 {
        listen.tick(vec![]);
    }
    assert!(
        listen
            .segment(segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled(),
        "the CompileSegment wire op must compile the fluid segment at its apply tick"
    );

    // Decompile via wire; confirm it surfaces UserRequested and reverts.
    listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
        request_id: 2,
        segment_id,
        operations: vec![SegmentOp::DecompileSegment],
    })]);
    let mut all_events = Vec::new();
    for _ in 0..4 {
        all_events.extend(listen.tick(vec![]));
    }
    assert!(
        all_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentDecompiled {
                segment,
                reason: DecompileReason::UserRequested,
            } if *segment == segment_id
        )),
        "the DecompileSegment wire op must surface as a listen-host \
         SegmentDecompiled(UserRequested) event, got {all_events:?}"
    );
    assert!(
        !listen
            .segment(segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled(),
        "the fluid segment is interpreted again after the wire-driven decompile"
    );
}

/// Regression: `SegmentMutationApplied` events must flow through
/// `ListenHost::tick`. The server's per-client `SendTick` payload is
/// translated into `LocalClientEvent::SegmentMutationApplied`, so callers
/// observe applied mutations without cache spelunking.
#[test]
fn listen_mode_mutation_applied_event_observed() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen.add_segment(WorldId(0), empty_segment()).unwrap();

    // Submit three mutations on successive ticks. Each produces exactly one
    // `SegmentMutationAccepted` (on submission) and one
    // `SegmentMutationApplied` `min_apply_latency` (= 3) ticks later. With
    // submissions on ticks 1/2/3 (submit ticks 0/1/2), the applies land on
    // ticks 3/4/5 respectively — so id=1 applies inside the loop's third
    // iteration, and id=2/id=3 land on the two drain ticks below.
    let mut accepted_ids = Vec::new();
    let mut applied_ids = Vec::new();

    for request_id in [1u64, 2, 3] {
        let events = listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
            request_id,
            segment_id,
            operations: vec![SegmentOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
        })]);
        for e in &events {
            match e {
                LocalClientEvent::SegmentMutationAccepted { request_id, .. } => {
                    accepted_ids.push(*request_id);
                }
                LocalClientEvent::SegmentMutationApplied(a) => {
                    applied_ids.push(a.request_id);
                }
                _ => {}
            }
        }
    }
    // Drain two more ticks (apply ticks 4 and 5) so the last two submitted
    // mutations land.
    for _ in 0..2 {
        let drain_events = listen.tick(vec![]);
        for e in &drain_events {
            if let LocalClientEvent::SegmentMutationApplied(a) = e {
                applied_ids.push(a.request_id);
            }
        }
    }

    assert_eq!(accepted_ids, vec![1, 2, 3]);
    assert_eq!(applied_ids, vec![1, 2, 3]);
}

/// Smoke test for `WorldMutationRequest` end-to-end:
/// add two power nodes via pending-in-batch refs, connect them in the
/// same request, and verify the resulting `AppliedWorldMutation`
/// carries id mappings for both nodes and no op failures.
#[test]
fn power_topology_request_add_add_connect_applied() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    // A segment is needed so the world is non-empty; the power nodes
    // themselves are world-scoped and don't require segment placement.
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    let request = WorldMutationRequest {
        request_id: 1,
        world_id,
        ops: factory_protocol::world_ops![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ],
    };

    // The submission tick accepts + schedules for `apply_at_tick = current +
    // min_apply_latency = 3`; the apply lands on the third tick once
    // `execute_tick_impl` drains pending at `apply_tick = current + 1 = 3`.
    let accept_events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);

    assert!(
        accept_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::WorldMutationAccepted { request_id: 1, .. }
        )),
        "expected WorldMutationAccepted, got {accept_events:?}"
    );
    assert!(
        !accept_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply on the submission tick (apply_at_tick=3), got {accept_events:?}"
    );

    // Tick 2: drain key current+1 = 2 < 3, still not applied.
    let events2 = listen.tick(vec![]);
    assert!(
        !events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply at tick 2 (apply_at_tick=3), got {events2:?}"
    );

    // Tick 3: drain key current+1 = 3 == apply_at_tick, applies now.
    let events = listen.tick(vec![]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected WorldMutationApplied for request_id=1");

    assert_eq!(
        applied.id_mappings.power_nodes.len(),
        2,
        "expected 2 power-node id mappings (pending→real), got {:?}",
        applied.id_mappings.power_nodes,
    );
    assert!(
        applied.op_failures.is_empty(),
        "expected no op failures, got {:?}",
        applied.op_failures,
    );
}

/// A `ConnectPowerNodes` op whose two endpoints live in different worlds
/// fails at apply time. Best-effort: the op surfaces as a per-op
/// failure in `AppliedWorldMutation::op_failures` rather than rejecting
/// the whole request. Clients that want all-or-nothing should use the
/// client-side validator before submitting (see
/// `client_side_validator_rejects_cross_world_pre_submission`).
#[test]
fn power_topology_cross_world_connect_surfaces_as_op_failure() {
    let mut listen = ListenHost::new();
    let world_a = WorldId(0);
    let world_b = listen
        .client_mut()
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    // One power node per world via the synchronous fixture path.
    let node_a = listen.add_power_node(world_a);
    let node_b = listen.add_power_node(world_b);

    // Cross-world connect targeted at world A (ref b belongs to world B).
    let request = WorldMutationRequest {
        request_id: 1,
        world_id: world_a,
        ops: factory_protocol::world_ops![PowerTopologyOp::ConnectPowerNodes {
            a: PowerNodeIdRef::External {
                node: node_a,
                generation: 0,
            },
            b: PowerNodeIdRef::External {
                node: node_b,
                generation: 0,
            },
        }],
    };

    // Submission tick accepts + schedules for apply_at_tick = current +
    // min_apply_latency = 3; ticks 1 and 2 drain below the apply key.
    let accept_events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);
    assert!(
        !accept_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply on the submission tick (apply_at_tick=3), got {accept_events:?}"
    );
    let events2 = listen.tick(vec![]);
    assert!(
        !events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply at tick 2 (apply_at_tick=3), got {events2:?}"
    );

    // Tick 3: drain key current+1 = 3 == apply_at_tick, applies now.
    let events = listen.tick(vec![]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected WorldMutationApplied for request_id=1");

    assert_eq!(applied.op_failures.len(), 1);
    let (op_index, _kind) = &applied.op_failures[0];
    assert_eq!(*op_index, 0);
}

/// `WorldMutator::request_power_topology` runs the validator
/// locally. A cross-world ref is caught before any wire output is
/// emitted — no `SendWorldMutationRequest`, no `pending_count`
/// increment.
#[test]
fn client_side_validator_rejects_cross_world_pre_submission() {
    use factory_client::{NetworkedClient, WorldMutationError};
    use factory_protocol::power_topology::WorldMutationErrorKind;

    let mut client = NetworkedClient::new_standalone();
    let world_a = WorldId(0);
    let world_b = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    let node_a_local = client
        .host_mut()
        .universe_mut()
        .world_mut(world_a)
        .unwrap()
        .add_power_node();
    let node_b_local = client
        .host_mut()
        .universe_mut()
        .world_mut(world_b)
        .unwrap()
        .add_power_node();

    let ops = vec![PowerTopologyOp::ConnectPowerNodes {
        a: PowerNodeIdRef::External {
            node: factory_client::factory_types::PowerNodeRef::new(world_a, node_a_local),
            generation: 0,
        },
        b: PowerNodeIdRef::External {
            node: factory_client::factory_types::PowerNodeRef::new(world_b, node_b_local),
            generation: 0,
        },
    }];

    let result = client
        .world_mut(world_a)
        .unwrap()
        .mutations()
        .request_power_topology(ops);

    match result {
        Err(WorldMutationError::InvalidPowerTopology {
            op_index,
            kind:
                WorldMutationErrorKind::CrossWorld {
                    ref_world,
                    request_world,
                    ..
                },
        }) => {
            assert_eq!(op_index, 0);
            assert_eq!(ref_world, world_b);
            assert_eq!(request_world, world_a);
        }
        other => panic!("expected InvalidPowerTopology(CrossWorld), got {:?}", other),
    }

    // No wire-level pending request was allocated — the validator
    // short-circuited before `next_request_id` bumped.
    assert_eq!(
        client
            .world_mut(world_a)
            .unwrap()
            .mutations()
            .pending_count(),
        0,
        "no request_id should be allocated on a locally-rejected submission",
    );
}

/// Connect two power nodes, then disconnect them in a second request.
/// Verifies the disconnect op is applied and the network splits — both
/// applies produce an `AppliedWorldMutation` with zero op failures.
#[test]
fn power_topology_disconnect_roundtrip_splits_network() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Setup: two nodes in one world, connect them via a single wire request.
    let connect_req = WorldMutationRequest {
        request_id: 1,
        world_id,
        ops: factory_protocol::world_ops![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ],
    };
    // Submission tick accepts + schedules for apply_at_tick = current +
    // min_apply_latency = 3; the connect applies on the third tick.
    let accept_events = listen.tick(vec![LocalClientRequest::PowerTopology(connect_req)]);
    assert!(
        !accept_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "connect must not apply on the submission tick (apply_at_tick=3), got {accept_events:?}"
    );
    let events2 = listen.tick(vec![]);
    assert!(
        !events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "connect must not apply at tick 2 (apply_at_tick=3), got {events2:?}"
    );
    let connect_events = listen.tick(vec![]);
    let connect_applied = connect_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("connect applied");
    assert!(connect_applied.op_failures.is_empty());

    // Resolve the real power-node ids from id_mappings.
    let node_local_0 = connect_applied.id_mappings.power_nodes[0].1;
    let node_local_1 = connect_applied.id_mappings.power_nodes[1].1;
    let node_0 = factory_client::factory_types::PowerNodeRef::new(world_id, node_local_0);
    let node_1 = factory_client::factory_types::PowerNodeRef::new(world_id, node_local_1);

    // Both nodes should now live in the same network.
    let net_before = {
        let universe = listen.client().universe();
        let world = universe.world(world_id).unwrap();
        assert_eq!(
            world.network_for_node(node_0),
            world.network_for_node(node_1),
            "nodes should share a network after connect",
        );
        world.network_for_node(node_0)
    };

    // Now disconnect via a second wire request.
    let disconnect_req = WorldMutationRequest {
        request_id: 2,
        world_id,
        ops: factory_protocol::world_ops![PowerTopologyOp::DisconnectPowerNodes {
            a: PowerNodeIdRef::External {
                node: node_0,
                generation: 0,
            },
            b: PowerNodeIdRef::External {
                node: node_1,
                generation: 0,
            },
        }],
    };
    // Same apply latency for the disconnect request: accept on submission,
    // apply on the third tick.
    let disc_accept = listen.tick(vec![LocalClientRequest::PowerTopology(disconnect_req)]);
    assert!(
        !disc_accept
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2)),
        "disconnect must not apply on the submission tick (apply_at_tick=3), got {disc_accept:?}"
    );
    let disc_events2 = listen.tick(vec![]);
    assert!(
        !disc_events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2)),
        "disconnect must not apply at tick 2 (apply_at_tick=3), got {disc_events2:?}"
    );
    let disc_events = listen.tick(vec![]);
    let disc_applied = disc_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2 => Some(a),
            _ => None,
        })
        .expect("disconnect applied");
    assert!(
        disc_applied.op_failures.is_empty(),
        "disconnect op failures: {:?}",
        disc_applied.op_failures,
    );

    // The two nodes now live in different networks. At least one of them
    // must have been reallocated (the disconnect split produces a new
    // singleton network for one side).
    let universe = listen.client().universe();
    let world = universe.world(world_id).unwrap();
    let net_0_after = world.network_for_node(node_0);
    let net_1_after = world.network_for_node(node_1);
    assert_ne!(
        net_0_after, net_1_after,
        "networks must have split after disconnect",
    );
    assert!(
        net_0_after == net_before || net_1_after == net_before,
        "one of the post-disconnect networks should retain the original id, \
         but before={:?} after0={:?} after1={:?}",
        net_before,
        net_0_after,
        net_1_after,
    );
}

/// Multi-op request: create a passive generator and attach it to a
/// pre-existing node, all in one wire request. Verifies the
/// `PendingInBatch` → real-id resolution for `PassiveGeneratorIdRef`
/// works across ops within a single batch and that the attach lands.
#[test]
fn power_topology_creation_chain_attaches_generator() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Pre-existing node via the synchronous fixture path.
    let node = listen.add_power_node(world_id);

    let request = WorldMutationRequest {
        request_id: 1,
        world_id,
        ops: factory_protocol::world_ops![
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 1000,
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::External {
                    node,
                    generation: 0,
                },
            },
        ],
    };

    // Submission tick accepts + schedules for apply_at_tick = current +
    // min_apply_latency = 3; the attach chain applies on the third tick.
    let accept_events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);
    assert!(
        !accept_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply on the submission tick (apply_at_tick=3), got {accept_events:?}"
    );
    let events2 = listen.tick(vec![]);
    assert!(
        !events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "mutation must not apply at tick 2 (apply_at_tick=3), got {events2:?}"
    );
    let events = listen.tick(vec![]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected WorldMutationApplied for request_id=1");

    assert_eq!(
        applied.id_mappings.passive_generators.len(),
        1,
        "expected 1 passive-generator id mapping, got {:?}",
        applied.id_mappings.passive_generators,
    );
    let (pending_idx, _gen_id, _gen) = applied.id_mappings.passive_generators[0];
    assert_eq!(pending_idx, 0);
    assert!(
        applied.op_failures.is_empty(),
        "expected no op failures (AttachPassiveGenerator resolved \
         PendingInBatch(0) → real id and attached), got {:?}",
        applied.op_failures,
    );

    // Verify the attach landed: the node's network now reports non-zero
    // capacity sourced from the 1000 output_per_tick generator.
    let universe = listen.client().universe();
    let world = universe.world(world_id).unwrap();
    let network = world
        .network_for_node(node)
        .expect("node must belong to a network");
    let stats = world
        .network_stats(network)
        .expect("network should have stats");
    assert!(
        stats.capacity > 0,
        "post-attach capacity should be non-zero, got {}",
        stats.capacity,
    );
}

/// Best-effort semantics: three-op batch where the middle op (a
/// `DetachPassiveConsumer` on a consumer that was never attached) fails.
/// Ops 0 and 2 succeed, op 1 lands in `op_failures`.
#[test]
fn power_topology_best_effort_partial_success() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    let request = WorldMutationRequest {
        request_id: 1,
        world_id,
        ops: factory_protocol::world_ops![
            // 0: succeeds — allocates a new power node.
            PowerTopologyOp::AddPowerNode,
            // 1: fails — consumer was never attached (AddPassiveConsumer does
            //    not auto-attach), so DetachPassiveConsumer returns NotAttached.
            PowerTopologyOp::AddPassiveConsumer { power: 500 },
        ],
    };

    // Setup: create the consumer first, then a second request performs the
    // (add_node, detach_unattached, add_node_2) mix so op 1 fails and 0/2 pass.
    // Submission tick accepts + schedules for apply_at_tick = current +
    // min_apply_latency = 3; the setup applies on the third tick.
    let setup_accept = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);
    assert!(
        !setup_accept
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "setup must not apply on the submission tick (apply_at_tick=3), got {setup_accept:?}"
    );
    let setup_events2 = listen.tick(vec![]);
    assert!(
        !setup_events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1)),
        "setup must not apply at tick 2 (apply_at_tick=3), got {setup_events2:?}"
    );
    let setup_events = listen.tick(vec![]);
    let setup_applied = setup_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("setup applied");
    assert!(setup_applied.op_failures.is_empty());
    let (_, consumer_id, _) = setup_applied.id_mappings.passive_consumers[0];

    let partial = WorldMutationRequest {
        request_id: 2,
        world_id,
        ops: factory_protocol::world_ops![
            // 0: succeeds — fresh node allocation.
            PowerTopologyOp::AddPowerNode,
            // 1: fails — consumer is not currently attached to any node.
            PowerTopologyOp::DetachPassiveConsumer {
                id: factory_protocol::power_topology::PassiveConsumerIdRef::External {
                    id: consumer_id,
                    generation: 0,
                },
            },
            // 2: succeeds — another fresh node allocation.
            PowerTopologyOp::AddPowerNode,
        ],
    };

    // Same apply latency for the best-effort request: accept on submission,
    // apply on the third tick.
    let partial_accept = listen.tick(vec![LocalClientRequest::PowerTopology(partial)]);
    assert!(
        !partial_accept
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2)),
        "best-effort must not apply on the submission tick (apply_at_tick=3), got {partial_accept:?}"
    );
    let partial_events2 = listen.tick(vec![]);
    assert!(
        !partial_events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2)),
        "best-effort must not apply at tick 2 (apply_at_tick=3), got {partial_events2:?}"
    );
    let events = listen.tick(vec![]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 2 => Some(a),
            _ => None,
        })
        .expect("best-effort applied");

    // Both AddPowerNode ops (indices 0 and 2) succeeded → 2 id mappings.
    assert_eq!(
        applied.id_mappings.power_nodes.len(),
        2,
        "expected 2 power-node id mappings (ops 0 + 2 succeeded), got {:?}",
        applied.id_mappings.power_nodes,
    );
    // Exactly one failure, at op index 1, naming NotAttached via
    // the apply executor's `ApplyFailed` wrapping.
    assert_eq!(applied.op_failures.len(), 1);
    let (op_index, kind) = &applied.op_failures[0];
    assert_eq!(*op_index, 1);
    match kind {
        factory_protocol::power_topology::WorldMutationErrorKind::ApplyFailed {
            reason, ..
        } => assert!(
            reason.contains("NotAttached"),
            "expected NotAttached in reason, got {}",
            reason,
        ),
        other => panic!("expected ApplyFailed, got {other:?}"),
    }
}

/// Observed-factory cache sync: after a `WorldMutationRequest` that
/// attaches a power-consuming factory to a generator-backed node, the
/// client's `factory_cache` for that factory must reflect the post-apply
/// satisfaction. `AppliedWorldMutation::affected_factories` is populated
/// by the apply executor for each attach/detach/connect/disconnect op;
/// the listen-host path relies on the segment's power orchestrator to
/// flag `satisfaction_changed_bitmap` so `post_tick_sync` syncs the
/// observed cache entry.
#[test]
fn power_topology_attach_syncs_observed_factory_cache() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Pre-observe factory id 0 so the cache populates as soon as the
    // power orchestrator touches the factory.
    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);

    // Tick 1 (submit): create a power-consuming factory via the wire.
    // Scheduled for apply_at_tick = current + min_apply_latency = 3.
    let add_factory = SegmentMutationRequest {
        request_id: 10,
        segment_id,
        operations: vec![SegmentOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::Consumer { power: 1000 }, 0, 0, cfg),
        }],
    };
    listen.tick(vec![LocalClientRequest::Mutation(add_factory)]);

    let factory = factory_client::factory_types::FactoryRef::new(segment_id, FactoryId::new(0));

    // Tick 2 (submit): single power-topology request — add node, add
    // generator, attach generator to node, attach factory to node.
    // Scheduled for apply_at_tick = current + min_apply_latency = 4. The
    // entity ref only validates the factory's segment-world at ingress (the
    // factory itself need not exist yet), and the add-factory (apply tick 3)
    // lands before this attach (apply tick 4), so the attach resolves the
    // real factory at apply time.
    let attach_req = WorldMutationRequest {
        request_id: 11,
        world_id,
        ops: factory_protocol::world_ops![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 1000,
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::PendingInBatch(0),
            },
            PowerTopologyOp::AttachToPowerNode {
                entity: factory_client::factory_types::PoweredEntityId::Factory(factory),
                node: PowerNodeIdRef::PendingInBatch(0),
            },
        ],
    };
    let attach_accept = listen.tick(vec![LocalClientRequest::PowerTopology(attach_req)]);
    assert!(
        !attach_accept
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 11)),
        "attach must not apply on the submission tick (apply_at_tick=4), got {attach_accept:?}"
    );

    // Tick 3: the add-factory (apply_at_tick=3) lands here; the attach
    // (apply_at_tick=4) has not yet applied.
    let tick3_events = listen.tick(vec![]);
    assert!(
        !tick3_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::WorldMutationApplied(a) if a.request_id == 11)),
        "attach must not apply at tick 3 (apply_at_tick=4), got {tick3_events:?}"
    );

    // Tick 4: drain key current+1 = 4 == apply_at_tick, attach applies now.
    let events = listen.tick(vec![]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::WorldMutationApplied(a) if a.request_id == 11 => Some(a),
            _ => None,
        })
        .expect("attach applied");
    assert!(applied.op_failures.is_empty(), "{:?}", applied.op_failures);

    // Run additional ticks so the segment's power orchestrator picks up
    // the new attach, computes satisfaction, and marks the factory in
    // `satisfaction_changed_bitmap` — which `post_tick_sync` syncs into
    // the observed `factory_cache` entry.
    for _ in 0..3 {
        listen.tick(vec![]);
    }

    let cache = listen
        .factory_cache(segment_id)
        .expect("factory cache should exist after observe");
    let entry = cache
        .get(FactoryId::new(0))
        .expect("cache entry should exist for observed factory");
    assert!(
        entry.power_satisfaction() > 0,
        "post-attach power satisfaction should be non-zero, got {}",
        entry.power_satisfaction(),
    );
}

/// Listen-host round-trip for the
/// spatial-segment wire family. Submits a
/// `LocalClientRequest::SpatialMutation` (SetStationDroneCount Add(3))
/// after wire-flow-adding a station, advances ticks so the server
/// schedules+applies, and verifies:
/// - `SpatialMutationAccepted` fires (broadcast → local client).
/// - `SpatialMutationApplied` fires (per-tick SpatialTick drain → local client).
/// - Spatial state reflects the change (2 initial + 3 = 5 local drones).
/// - **Single-apply invariant**: under shared-memory ListenHost, the
///   wire op applies exactly ONCE (counts == 5, not 8 = double apply).
#[test]
fn listen_mode_spatial_mutation_roundtrip_fires_applied() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    // Power scaffolding for the station.
    let power_node = listen.add_power_node(world_id);
    let pg = listen.add_passive_generator(world_id, 10_000);
    listen.attach_passive_generator(pg, power_node).unwrap();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let _ = cfg;
    // Register a drone network on the spatial side.
    listen.spatial_mut().add_drone_network();
    let segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Add a station via the segment-family wire flow
    // (SegmentOp::AddStation). Public-API-only setup.
    let station_spec = SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(ItemType::from(1u16), 100, true)],
            SlotLimitConfigId(0),
        ),
        seed: factory_client::factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    };
    let add_req = SegmentMutationRequest {
        request_id: 100,
        segment_id,
        operations: vec![SegmentOp::AddSlotBank { spec: station_spec }],
    };
    // AddStation schedules for apply_at_tick = current + min_apply_latency = 3;
    // it applies on the third tick.
    let add_accept = listen.tick(vec![LocalClientRequest::Mutation(add_req)]);
    assert!(
        !add_accept.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 100
        )),
        "AddSlotBank must not apply on the submission tick (apply_at_tick=3), got {add_accept:?}",
    );
    let add_events2 = listen.tick(vec![]);
    assert!(
        !add_events2.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 100
        )),
        "AddSlotBank must not apply at tick 2 (apply_at_tick=3), got {add_events2:?}",
    );
    let add_events = listen.tick(vec![]);
    assert!(
        add_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SegmentMutationApplied(a) if a.request_id == 100
        )),
        "AddSlotBank applied, got {add_events:?}",
    );
    let station_local_id = SlotBankId::new(0);

    // Read the station's current generation sidecar.
    let generation = listen
        .universe()
        .segment_arc(segment_id)
        .expect("segment present")
        .lock()
        .expect("segment lock")
        .port_state()
        .slot_banks()
        .generation(station_local_id.idx())
        .expect("station id in range")
        .raw();

    // Submit the spatial mutation: add 3 local drones (current = 2).
    let req = SpatialSegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: station_local_id,
                generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(3),
        }],
    };
    // The spatial wire family is scheduled with the same effective floor:
    // apply_at_tick = current + min_apply_latency = 3. Accept on the
    // submission tick, apply on the third tick.
    let accept_events = listen.tick(vec![LocalClientRequest::SpatialMutation(req)]);

    assert!(
        accept_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SpatialMutationAccepted { request_id: 1, .. }
        )),
        "expected SpatialMutationAccepted{{request_id=1}} event, got {accept_events:?}",
    );
    assert!(
        !accept_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SpatialMutationApplied(a) if a.request_id == 1
        )),
        "spatial mutation must not apply on the submission tick (apply_at_tick=3), got {accept_events:?}",
    );

    // Intermediate tick: drain key current+1 below apply_at_tick, still not applied.
    let events2 = listen.tick(vec![]);
    assert!(
        !events2.iter().any(|e| matches!(
            e,
            LocalClientEvent::SpatialMutationApplied(a) if a.request_id == 1
        )),
        "spatial mutation must not apply at the intermediate tick (apply_at_tick=3), got {events2:?}",
    );

    // Apply tick: drain key current+1 == apply_at_tick, applies now.
    let events = listen.tick(vec![]);
    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::SpatialMutationApplied(a) if a.request_id == 1
        )),
        "expected SpatialMutationApplied event with request_id=1, got {events:?}",
    );

    // Drone count reflects exactly ONE apply: 2 + 3 = 5. If both
    // server and a phantom client-side apply ran against the shared
    // SpatialSim, we'd see 2 + 3 + 3 = 8 instead — the single-apply
    // invariant under shared memory.
    let total = listen
        .spatial()
        .segment_spatial(segment_id)
        .expect("segment spatial state present")
        .lock()
        .expect("spatial lock")
        .station_index()
        .available_drones_for_mode(station_local_id, TransportMode::Local);
    assert_eq!(
        total, 5,
        "single shared-memory apply: 2 initial + 3 = 5; got {total}"
    );
}

/// listen-mode: the SERVER-ORIGIN spatial-segment forwarder
/// (`ListenHost::schedule_server_spatial_segment_mutation`). Unlike the client
/// `LocalClientRequest::SpatialMutation` lane, a server-origin schedule emits
/// **no** `SpatialMutationAccepted` local ack (there is no originating client —
/// the shared sim applies it server-side); the apply itself still surfaces via
/// the origin-agnostic per-tick `SpatialMutationApplied`. Confirms:
/// - schedule via the forwarder applies at the floor in shared memory (2 → 5),
///   exactly once, with `SpatialMutationApplied` but never
///   `SpatialMutationAccepted`;
/// - a second server-origin schedule is cancellable pre-apply via
///   `ListenHost::cancel_scheduled` (a `Cancelled` event fires and the op never
///   applies).
#[test]
fn listen_mode_schedule_server_spatial_segment_forwarder() {
    let mut listen = ListenHost::new();
    let world_id = WorldId(0);
    // Power scaffolding + a drone network for the station.
    let power_node = listen.add_power_node(world_id);
    let pg = listen.add_passive_generator(world_id, 10_000);
    listen.attach_passive_generator(pg, power_node).unwrap();
    let _cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    listen.spatial_mut().add_drone_network();
    let segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Add a station (2 local drones) via the segment-family wire flow, then
    // advance to its apply tick (current + floor = 3).
    let station_spec = SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(ItemType::from(1u16), 100, true)],
            SlotLimitConfigId(0),
        ),
        seed: factory_client::factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    };
    listen.tick(vec![LocalClientRequest::Mutation(SegmentMutationRequest {
        request_id: 100,
        segment_id,
        operations: vec![SegmentOp::AddSlotBank { spec: station_spec }],
    })]);
    listen.tick(vec![]);
    listen.tick(vec![]);
    let station_local_id = SlotBankId::new(0);
    let generation = listen
        .universe()
        .segment_arc(segment_id)
        .expect("segment present")
        .lock()
        .expect("segment lock")
        .port_state()
        .slot_banks()
        .generation(station_local_id.idx())
        .expect("station id in range")
        .raw();

    let drones = |listen: &ListenHost| {
        listen
            .spatial()
            .segment_spatial(segment_id)
            .expect("segment spatial present")
            .lock()
            .expect("spatial lock")
            .station_index()
            .available_drones_for_mode(station_local_id, TransportMode::Local)
    };
    assert_eq!(drones(&listen), 2, "station seeded with 2 local drones");

    // Server-origin schedule via the forwarder: Add(3) local drones. The
    // returned event stream is EMPTY (no SpatialMutationAccepted ack).
    let (_handle, sched_events) = listen
        .schedule_server_spatial_segment_mutation(
            segment_id,
            vec![SpatialSegmentOp::SetStationDroneCount {
                station: StationWireRef {
                    id: station_local_id,
                    generation,
                },
                mode: TransportMode::Local,
                change: DroneCountChange::Add(3),
            }],
            3,
        )
        .expect("server-origin schedule");
    assert!(
        sched_events.is_empty(),
        "server-origin schedule emits no local ack, got {sched_events:?}",
    );

    // Advance through apply (apply_at_tick = current + floor). No
    // SpatialMutationAccepted ever fires; SpatialMutationApplied does.
    let mut applied = false;
    for _ in 0..3 {
        let events = listen.tick(vec![]);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, LocalClientEvent::SpatialMutationAccepted { .. })),
            "server-origin op must never emit SpatialMutationAccepted, got {events:?}",
        );
        if events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SpatialMutationApplied(_)))
        {
            applied = true;
        }
    }
    assert!(
        applied,
        "the server-origin op surfaced SpatialMutationApplied within the floor window",
    );
    assert_eq!(
        drones(&listen),
        5,
        "single shared-memory apply: 2 + 3 = 5 (not 8)",
    );

    // A second server-origin schedule is cancellable pre-apply. Use delay 5 so
    // cancel_at_tick (= current + floor 3) is strictly below apply_at_tick.
    let (handle2, _) = listen
        .schedule_server_spatial_segment_mutation(
            segment_id,
            vec![SpatialSegmentOp::SetStationDroneCount {
                station: StationWireRef {
                    id: station_local_id,
                    generation,
                },
                mode: TransportMode::Local,
                change: DroneCountChange::Add(10),
            }],
            5,
        )
        .expect("second server-origin schedule");
    let cancel_events = listen.cancel_scheduled(handle2).expect("cancel pre-apply");
    assert!(
        cancel_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::Cancelled { handle, .. } if *handle == handle2
        )),
        "cancel_scheduled emits a Cancelled event, got {cancel_events:?}",
    );
    // Tick well past the cancelled op's apply tick — it must never apply.
    for _ in 0..6 {
        listen.tick(vec![]);
    }
    assert_eq!(
        drones(&listen),
        5,
        "the cancelled server-origin op never applied (still 5, not 15)",
    );
}

/// `ListenHost::restore_spatial_snapshot` re-asserts the
/// lead-time floor at restore (atomically, before the state swap), like its
/// `DedicatedServer` sibling. The host's embedded `SpatialSim` runs the
/// scheduler, so the floor applies — a restore that drifts
/// `drone_pipeline_delay` above what `min_apply_latency` allows panics here
/// rather than deferring to the next `server_view()`.
#[test]
#[should_panic(expected = "lead-time floor")]
fn listen_mode_restore_spatial_snapshot_rejects_subfloor_delay() {
    // Default host: min_apply_latency 3 (floor for the default delay-1
    // spatial). A delay-5 restore needs floor 7 > 3 — must panic at restore.
    let mut listen = ListenHost::new();
    let donor = factory_drone::SpatialSim::with_pipeline_delay(5);
    let snap = donor.spatial_snapshot(listen.universe());
    listen.restore_spatial_snapshot(snap);
}

// =========================================================================
// ambient observational-event parity (listen-host mirror of the
// networked `ClientOutput` family: GhostBuildFailed / DispatchAborted /
// CargoDropped). Each event rides the local client's per-tick `SpatialTick`
// frame (built authoritatively by `encode_per_client_tick_frames` for the
// LISTEN_HOST_LOCAL_CLIENT) and is drained in the translator's
// `SendAddonTick` arm. The networked siblings are covered by the
// `client_server_integration` construction / drone-cargo suites; these
// assert the single-player embedder observes the same signals.
// =========================================================================

/// Zero-energy, 10-tick fixed-travel transport cost (the construction tests'
/// convention): the power gate passes with `PowerBufferId::NONE` (no core
/// buffer entity) and every trip leg is a flat 10 ticks.
fn zero_cost_transport() -> factory_drone::TransportCostConfig {
    factory_drone::TransportCostConfig {
        local_static_energy: 0,
        local_energy_per_distance: 0,
        local_static_ticks: 10,
        local_distance_per_tick: 0,
        global_static_energy: 0,
        global_energy_per_distance: 0,
        global_static_ticks: 10,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    }
}

/// Places a zero-cost construction depot in `world` (anchored to `segment`)
/// with `drones` construction drones and the [`zero_cost_transport`] config,
/// so a placed ghost dispatches. `material_station` links the depot to a
/// material station (or `NO_MATERIAL_STATION` for a bill-less depot).
fn place_depot(
    listen: &mut ListenHost,
    world: WorldId,
    segment: SegmentId,
    drones: u16,
    material_station: factory_client::factory_types::SlotBankRef,
    material_station_generation: u16,
) {
    listen
        .spatial_mut()
        .set_construction_transport_cost(world, zero_cost_transport());
    assert!(
        listen.spatial_mut().place_construction_depot(
            world,
            factory_drone::ConstructionDepot {
                segment,
                coords: GlobalPosition::at_origin(0, 0),
                pool: factory_drone::ConstructionDronePool {
                    total: drones,
                    in_flight: 0,
                },
                material_station,
                material_station_generation,
                power_buffer: PowerBufferId::NONE,
                power_buffer_generation: PowerBufferGeneration::ZERO,
            },
        ),
        "world already had a construction depot"
    );
}

/// the listen-host parity arm for `GhostBuildFailed`. A ghost
/// whose born-config `Add` fails per-op (a Belt to a non-existent router)
/// surfaces `LocalClientEvent::GhostBuildFailed { AddFailed }` — the
/// single-player mirror of the networked `ClientOutput::GhostBuildFailed`
/// (the `construction_ghost_failed_add_tears_down_symmetrically_two_clients`
/// server test covers the same scenario over the wire). Drained from the
/// local `SpatialTick` frame's `construction_events`.
#[test]
fn listen_mode_ghost_build_failed_surfaces_event() {
    use factory_client::factory_core::logistics::RouterPortSlot;
    use factory_client::factory_core::logistics::router::RouterPortKind;
    use factory_client::factory_core::world::ConstructionSpec;
    use factory_client::factory_core::world::RouterIdRef;
    use factory_client::factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, PendingEdgeSpec,
    };
    use factory_client::factory_types::{RouterGeneration, RouterId};

    let world = WorldId(0);
    let mut listen = ListenHost::with_min_apply_latency(3);
    let segment_id = listen.add_segment(world, empty_segment()).unwrap();
    place_depot(
        &mut listen,
        world,
        segment_id,
        1,
        factory_drone::ConstructionDepot::NO_MATERIAL_STATION,
        0,
    );

    // Let the depot settle for a few ticks before placing the ghost.
    for _ in 0..5 {
        listen.tick(vec![]);
    }

    // Born-config Belt to a non-existent router → the Add applies with a
    // per-op failure (no entity created), exercising the failure teardown.
    let spec = ConstructionSpec::Belt(PendingEdgeSpec {
        from: BeltEndpointRef::Dangling,
        to: BeltEndpointRef::Connected(ConnectionTarget::Router {
            router: RouterIdRef::External {
                id: RouterId::new(99),
                generation: RouterGeneration::from_raw(0),
            },
            slot: RouterPortSlot::append(RouterPortKind::Priority),
        }),
        belt_length: 128,
        belt_speed: 1,
    });
    listen.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        spec.into(),
        GlobalPosition::at_origin(9, 9),
    );

    // Drive past dispatch → flight → arrival → the failed born-config Add.
    let mut events = Vec::new();
    for _ in 0..40 {
        events.extend(listen.tick(vec![]));
    }

    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::GhostBuildFailed {
                reason: factory_drone::GhostBuildFailureReason::AddFailed,
                ..
            }
        )),
        "the failed born-config Add must surface a listen-host GhostBuildFailed \
         event, got {events:?}"
    );
}

// ---- material-station construction helpers (T1/T3) ----

/// Reads the reserved-outgoing count on `station` slot `slot` (the material
/// reservation the dispatch step stamps at the pickup leg).
fn slot_reserved(
    listen: &ListenHost,
    station: factory_client::factory_types::SlotBankRef,
    slot: u32,
) -> u16 {
    listen
        .universe()
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(station.local)
        .and_then(|s| s.reserved_outgoing(slot as usize))
        .unwrap_or(0)
}

fn slot_items(
    listen: &ListenHost,
    station: factory_client::factory_types::SlotBankRef,
    slot: u32,
) -> u16 {
    listen
        .universe()
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_bank(station.local)
        .map(|s| s.item_count_unchecked(slot as usize))
        .unwrap_or(0)
}

fn station_generation(
    listen: &ListenHost,
    station: factory_client::factory_types::SlotBankRef,
) -> u16 {
    listen
        .universe()
        .segment_arc(station.segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(station.local.idx())
        .unwrap()
        .raw()
}

/// Adds a single-slot material station (demand `item`, `capacity`, seeded with
/// `stock` items; restock demand suppressed via `min_batch_size = capacity`)
/// on `segment`, linked to drone `network`. Returns its ref.
fn setup_material_station(
    listen: &mut ListenHost,
    segment: SegmentId,
    network: DroneNetworkId,
    item: ItemType,
    capacity: u16,
    stock: u16,
    cfg: SlotLimitConfigId,
) -> factory_client::factory_types::SlotBankRef {
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_client::factory_spatial::TransportSeed;

    let station_config = SlotBankConfig::new(
        vec![SlotConfig::demand(item, capacity).with_min_batch_size(capacity)],
        cfg,
    );
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: station_config,
        seed: TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: network,
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        },
    });
    if stock > 0 {
        batch.slot_add_items(pending, SlotId(0), stock);
    }
    listen
        .commit_segment_batch(segment, batch)
        .expect("segment present")
        .expect("material station add commits");
    factory_client::factory_types::SlotBankRef::new(segment, SlotBankId::new(0))
}

/// the listen-host parity arm for `ConstructionDispatchAborted`,
/// AND the D2 verification that a material-step abort reaches the local
/// `SpatialTick` frame's `construction_events` (rather than the networked
/// recompute site, which is unreachable in listen-host: the authoritative
/// bridge produces a first-class `DispatchAborted`).
///
/// The abort needs a slot re-typed inside the **one-tick reserve→pickup
/// window** (a construction pickup `PortWithdraw` bounces the wave head). That
/// window (`dispatch → dispatch+1`, fixed by `MIN_CONSTRUCTION_TRAVEL_TICKS`)
/// cannot be hit *reactively* through the listen-host loop — the
/// `min_apply_latency` floor exceeds the one-tick lead — so the re-type is
/// **pre-scheduled** to land exactly at the pickup tick, off the empirically
/// pinned dispatch timing:
///
/// - ghost placed at `current == 3` ⇒ dispatch + reserve during the call
///   `3→4` (core tick 3), pickup withdraw during the call `4→5` (core tick 4);
///   so the re-type must apply at `apply_at_tick == 5`
/// - `schedule_server_mutation(delay = 3)` at `current == 2` ⇒
///   `apply_at_tick == 5`; the scheduled apply's pre-wave slot beats the
///   wave-head pickup, so the withdraw bounces
///
/// The networked sibling is the `depot_materials` `pickup_bounce_aborts_
/// dispatch_and_ghost_falls_back_to_intent` unit (same abort, `spatial.tick`
/// direct). If dispatch timing shifts, the mid-run `reserved == 4` assertion
/// fails loudly rather than silently skipping the abort.
#[test]
fn listen_mode_construction_dispatch_aborted_surfaces_event() {
    use factory_client::factory_core::world::{ConstructionSpec, SlotBankIdRef};
    use factory_client::factory_types::SlotBankGeneration;
    use factory_drone::GhostSpec;

    const IRON: ItemType = 101;
    const BOGUS: ItemType = 999;
    let world = WorldId(0);
    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen.add_segment(world, empty_segment()).unwrap();
    let network = listen.spatial_mut().add_drone_network();
    let station = setup_material_station(&mut listen, segment_id, network, IRON, 200, 10, cfg);
    let generation = station_generation(&listen, station);
    place_depot(&mut listen, world, segment_id, 1, station, generation);

    // Settle to current == 2, then pre-schedule the IRON→BOGUS re-type to
    // apply at tick 5 (the pickup tick for a ghost dispatched at core tick 3).
    for _ in 0..2 {
        listen.tick(vec![]);
    }
    assert_eq!(listen.current_tick(), 2);
    listen
        .schedule_server_mutation(
            world,
            segment_id,
            vec![SegmentOp::SetSlotItemType {
                bank: SlotBankIdRef::existing(
                    station.local,
                    SlotBankGeneration::from_raw(generation),
                ),
                slot: SlotId(0),
                item_type: Some(BOGUS),
            }],
            3,
        )
        .expect("re-type schedules");

    // current == 3: place the ghost (buffered → dispatched at core tick 3).
    listen.tick(vec![]);
    assert_eq!(listen.current_tick(), 3);
    listen.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        GhostSpec::with_materials(ConstructionSpec::FluidNode, vec![(IRON, 4)]),
        GlobalPosition::at_origin(3, 4),
    );

    // Call 3→4: dispatch + reserve the pickup leg.
    let mut events = listen.tick(vec![]);
    assert_eq!(listen.current_tick(), 4);
    assert_eq!(
        slot_reserved(&listen, station, 0),
        4,
        "dispatch must have reserved the 4-IRON pickup leg at core tick 3"
    );

    // Call 4→5: the re-type applies (apply_at_tick 5), then the pickup
    // withdraw bounces at the wave head → first-class DispatchAborted → the
    // frame's construction_events → the drained listen-host event. A couple
    // more ticks let the abort react settle.
    for _ in 0..4 {
        events.extend(listen.tick(vec![]));
    }

    let aborted_world = events.iter().find_map(|e| match e {
        LocalClientEvent::ConstructionDispatchAborted { world, .. } => Some(*world),
        _ => None,
    });
    assert_eq!(
        aborted_world,
        Some(world),
        "a material-step pickup bounce must surface a listen-host \
         ConstructionDispatchAborted for world {world:?}, got {events:?}"
    );

    // Non-vacuous: the ghost fell back to Intent and re-queued (untouched),
    // and the aborted event names it.
    let queue = listen.spatial().construction().world_build_queue(world);
    assert_eq!(queue.len(), 1, "the aborted ghost re-queued as Intent");
    let aborted_ghost = events.iter().find_map(|e| match e {
        LocalClientEvent::ConstructionDispatchAborted { ghost_id, .. } => Some(*ghost_id),
        _ => None,
    });
    assert_eq!(
        aborted_ghost,
        Some(queue[0]),
        "the DispatchAborted names the re-queued ghost"
    );
}

/// the listen-host parity arm for `CargoDropped`. A construction
/// drone picks up its material kit, then the depot's **material station is
/// removed** while the kit is aboard and the ghost is **cancelled**: the
/// cancel's aboard-gate reads the owner identity as gone and notifies via an
/// observational drop rather than donating the kit to a reused slot →
/// `LocalClientEvent::CargoDropped`. The single-player mirror of the networked
/// `ClientOutput::CargoDropped` (the `depot_materials`
/// `cancel_with_material_station_removed_notifies_cargo_dropped` unit covers
/// the same scenario, `spatial.tick` direct). Drained from the local
/// `SpatialTick` frame's `cargo_dropped`.
#[test]
fn listen_mode_cargo_dropped_surfaces_event() {
    use factory_client::factory_core::world::{ConstructionSpec, SlotBankIdRef};
    use factory_client::factory_types::SlotBankGeneration;
    use factory_drone::mutation::{GhostIdRef, GhostMutationRequest, GhostOp};
    use factory_drone::{GhostId, GhostSpec};

    const IRON: ItemType = 101;
    const QTY: u16 = 4;
    let world = WorldId(0);
    let mut listen = ListenHost::with_min_apply_latency(3);
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen.add_segment(world, empty_segment()).unwrap();
    let network = listen.spatial_mut().add_drone_network();
    let station = setup_material_station(&mut listen, segment_id, network, IRON, 200, 10, cfg);
    let station_gen = station_generation(&listen, station);
    place_depot(&mut listen, world, segment_id, 1, station, station_gen);

    // Place a bill-ghost (10-tick travel each way ⇒ a wide kit-aboard window).
    listen.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        GhostSpec::with_materials(ConstructionSpec::FluidNode, vec![(IRON, QTY)]),
        GlobalPosition::at_origin(3, 4),
    );

    // Tick until the pickup fires (kit aboard): the station slot debits.
    let mut guard = 0;
    while slot_items(&listen, station, 0) == 10 {
        listen.tick(vec![]);
        guard += 1;
        assert!(guard < 30, "the ghost never picked up its material kit");
    }
    assert_eq!(
        slot_items(&listen, station, 0),
        10 - QTY,
        "the pickup debited the kit — cargo is aboard"
    );

    // Resolve the (only) ghost — it's dispatched (Construction), so it's not in
    // the build queue; construct its ref from the segment + sequence 0.
    let ghost_gen = listen
        .spatial()
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(0)
        .expect("ghost 0 is live");
    let ghost_ref = GhostIdRef::External {
        id: GhostId::from_segment(segment_id, 0),
        generation: ghost_gen,
    };

    // Schedule the material-station removal, then (one tick later) the ghost
    // cancel — so the cancel applies strictly AFTER the removal and its
    // aboard-gate reads the owner as gone. Both land while the kit is still
    // aboard (10-tick travel ⇒ arrival is far off).
    listen
        .schedule_server_mutation(
            world,
            segment_id,
            vec![SegmentOp::RemoveSlotBank {
                bank: SlotBankIdRef::existing(
                    station.local,
                    SlotBankGeneration::from_raw(station_gen),
                ),
                cascade: false,
            }],
            3,
        )
        .expect("station removal schedules");
    listen.tick(vec![]);
    let mut events = listen.tick(vec![LocalClientRequest::GhostMutation(
        GhostMutationRequest {
            request_id: 1,
            world_id: world,
            operations: vec![GhostOp::CancelGhost { ghost: ghost_ref }],
        },
    )]);

    // Drive both applies + the drop react.
    for _ in 0..8 {
        events.extend(listen.tick(vec![]));
    }

    let drop = events.iter().find_map(|e| match e {
        LocalClientEvent::CargoDropped {
            station: s,
            item,
            qty,
            correlation,
        } => Some((*s, *item, *qty, *correlation)),
        _ => None,
    });
    let (drop_station, drop_item, drop_qty, _corr) = drop.unwrap_or_else(|| {
        panic!("the owner-gone cancel must surface a listen-host CargoDropped, got {events:?}")
    });
    assert_eq!(
        drop_station, station,
        "drop keyed on the removed material station"
    );
    assert_eq!(drop_item, IRON, "the dropped item is the kit line");
    assert_eq!(drop_qty, QTY, "the whole debited kit line dropped");
}

/// Regression: a ghost-family scheduled broadcast must NOT surface a
/// spatial-segment `SpatialMutationAccepted` on the listen-host.
///
/// The local-ack translator arm used to decode the tag-0 addon-scheduled
/// frame as the BARE `SpatialSegmentMutationScheduled` instead of the
/// `SpatialAddonScheduled` wrapper. rkyv roots archived values at the buffer
/// tail and the two family payloads are size-identical, so a ghost frame
/// with an empty op vec "successfully" validated as a segment scheduled —
/// `world_id` reinterpreted as a `SegmentId`, the ghost's `request_id`
/// echoed — and fired a spurious ack. (An op-carrying ghost frame usually
/// trips an op-discriminant check instead; the 0-op shape is the proven
/// garbage-validating trigger, and the server's ghost accept path has no
/// empty-batch rejection.)
///
/// The 1-op `PlaceGhost` twin is the acceptance positive control: ghost
/// schedule-time rejection reasons are payload-independent, so its ghost
/// landing proves the 0-op twin was accepted + broadcast too (guarding this
/// test against passing vacuously via a rejected request).
#[test]
fn listen_mode_ghost_schedule_fires_no_spatial_accepted() {
    use factory_client::factory_core::world::ConstructionSpec;
    use factory_drone::GhostSpec;
    use factory_drone::mutation::{GhostMutationRequest, GhostOp};

    let world = WorldId(0);
    let mut listen = ListenHost::new();
    let segment_id = listen.add_segment(world, empty_segment()).unwrap();

    // The proven trigger: a 0-op ghost mutation (accepted; applies as a no-op).
    let mut events = listen.tick(vec![LocalClientRequest::GhostMutation(
        GhostMutationRequest {
            request_id: 501,
            world_id: world,
            operations: vec![],
        },
    )]);
    // The positive control: a real placement through the same pipeline.
    events.extend(listen.tick(vec![LocalClientRequest::GhostMutation(
        GhostMutationRequest {
            request_id: 502,
            world_id: world,
            operations: vec![GhostOp::PlaceGhost {
                spec: Box::new(GhostSpec::new(ConstructionSpec::FluidNode)),
                segment: segment_id,
                coords: GlobalPosition::at_origin(1, 1),
            }],
        },
    )]));
    // Drive both applies (apply_at_tick = accept + min_apply_latency).
    for _ in 0..6 {
        events.extend(listen.tick(vec![]));
    }

    // Control landed ⇒ both requests were accepted + broadcast.
    let control_ghost_live = listen
        .spatial()
        .segment_spatial(segment_id)
        .expect("segment spatial present")
        .lock()
        .expect("spatial lock")
        .ghosts()
        .generation(0)
        .is_some();
    assert!(
        control_ghost_live,
        "the PlaceGhost control must land — proves the ghost requests were \
         accepted and their scheduled broadcasts fired, got {events:?}"
    );

    // The invariant under regression: no ghost-family broadcast may surface
    // a spatial-segment ack.
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::SpatialMutationAccepted { .. })),
        "ghost-family scheduled broadcasts must not surface \
         SpatialMutationAccepted, got {events:?}"
    );
}

// ---------------------------------------------------------------------------
// Segment power-buffer direct attach/detach forwarders (the setup-time
// fixture lane, siblings of `attach_to_power_node` / `detach_from_power`) and
// the `Universe::power_buffer_generation` snapshot read.
// ---------------------------------------------------------------------------

/// Reads the authoritative charge of a segment power buffer from the listen
/// host's shared universe.
fn buffer_charge(listen: &ListenHost, world: WorldId, buffer: PowerBufferRef) -> u32 {
    listen
        .universe()
        .world(world)
        .and_then(|w| w.power_buffer_charge(buffer))
        .expect("power buffer present")
}

/// The direct `ListenHost::{attach,detach}_power_buffer` forwarders drive the
/// full placement round-trip: a directly-added segment power buffer, once
/// attached to a satisfied power node, charges every tick; once detached, it
/// freezes as a fixed reservoir. Also exercises the four error paths the
/// shared `WorldMut` bodies surface unchanged (unknown node / stale-generation
/// attach / double attach / detach-while-unattached / stale-generation detach).
#[test]
fn listen_mode_power_buffer_attach_detach_roundtrip() {
    use factory_client::factory_core::power::PowerNodeError;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;

    let mut listen = ListenHost::new();
    let world = WorldId(0);

    // Power scaffolding: a generator sized far above the buffer's charge
    // demand, so the network sits at full satisfaction and the buffer fills.
    let node = listen.add_power_node(world);
    let pg = listen.add_passive_generator(world, 1_000_000);
    listen.attach_passive_generator(pg, node).unwrap();

    let segment = listen.add_segment(world, empty_segment()).unwrap();

    // Two directly-added buffers: `a` drives the round-trip, `b` the error
    // paths (kept unattached until its own asserts).
    const CAP: u32 = 100_000;
    const RATE: u32 = 1_000;
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(CAP, RATE);
    batch.add_power_buffer(CAP, RATE);
    let cr = listen
        .commit_segment_batch(segment, batch)
        .expect("segment present")
        .expect("power-buffer adds commit");
    let (a_local, a_gen) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    let (b_local, b_gen) = cr.added_power_buffers[1].expect("power-buffer adds are infallible");
    let buffer_a = PowerBufferRef::new(segment, a_local);
    let buffer_b = PowerBufferRef::new(segment, b_local);

    // --- error paths (on the still-unattached buffer `b`) ---
    // Unknown node: a node id that isn't in the world's graph.
    let bad_node = PowerNodeRef::new(world, PowerNodeId::new(9999));
    assert!(
        matches!(
            listen.attach_power_buffer(buffer_b, b_gen.raw(), bad_node),
            Err(PowerNodeError::NodeNotFound(_)),
        ),
        "attach to an unknown node must fail NodeNotFound",
    );
    // Stale generation: a claim that doesn't match the live sidecar.
    assert_eq!(
        listen.attach_power_buffer(buffer_b, b_gen.raw().wrapping_add(1), node),
        Err(PowerNodeError::EntityNotFound),
        "stale-generation attach must fail EntityNotFound",
    );
    // Detach while unattached.
    assert_eq!(
        listen.detach_power_buffer(world, buffer_b, b_gen.raw()),
        Err(PowerNodeError::NotConnected),
        "detach of an unattached buffer must fail NotConnected",
    );

    // --- round-trip: attach `a` ---
    listen
        .attach_power_buffer(buffer_a, a_gen.raw(), node)
        .expect("attach of a live buffer to a real node succeeds");
    // Double attach.
    assert_eq!(
        listen.attach_power_buffer(buffer_a, a_gen.raw(), node),
        Err(PowerNodeError::EntityAlreadyAttached),
        "re-attaching an attached buffer must fail EntityAlreadyAttached",
    );

    let charge_before = buffer_charge(&listen, world, buffer_a);
    for _ in 0..3 {
        listen.tick(vec![]);
    }
    let charge_attached = buffer_charge(&listen, world, buffer_a);
    // Non-vacuity: an attached buffer on a satisfied network charges. Were the
    // attach forwarder a no-op, charge would stay at `charge_before`.
    assert!(
        charge_attached > charge_before,
        "attached buffer must charge: {charge_before} -> {charge_attached}",
    );
    assert!(
        charge_attached < CAP,
        "the round-trip stays below capacity so detach freezes it mid-fill",
    );

    // Stale-generation detach on the attached buffer: the generation gate
    // fires before the attach state is touched, so a mismatched claim fails
    // without detaching.
    assert_eq!(
        listen.detach_power_buffer(world, buffer_a, a_gen.raw().wrapping_add(1)),
        Err(PowerNodeError::EntityNotFound),
        "stale-generation detach must fail EntityNotFound",
    );

    // --- detach `a`: fill stops ---
    listen
        .detach_power_buffer(world, buffer_a, a_gen.raw())
        .expect("detach of the attached buffer succeeds");
    let charge_at_detach = buffer_charge(&listen, world, buffer_a);
    for _ in 0..5 {
        listen.tick(vec![]);
    }
    let charge_after_detach = buffer_charge(&listen, world, buffer_a);
    // The detached buffer is a frozen reservoir: it retains its charge and no
    // longer fills. Were detach a no-op, charge would keep rising.
    assert_eq!(
        charge_after_detach, charge_at_detach,
        "detached buffer must stop filling (frozen reservoir)",
    );
}

/// `Universe::power_buffer_generation` mirrors the `storage_generation`
/// contract: it equals the `CommitResult` mint, is **liveness-blind** (a
/// tombstoned-not-yet-reused slot keeps its retained generation), bumps on
/// slot reuse, and is `None` for a missing segment or an out-of-range slot.
#[test]
fn power_buffer_generation_read_mirrors_mint_and_is_liveness_blind() {
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;

    let mut listen = ListenHost::new();
    let world = WorldId(0);
    let segment = listen.add_segment(world, empty_segment()).unwrap();

    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(100_000, 1_000);
    let cr = listen
        .commit_segment_batch(segment, batch)
        .expect("segment present")
        .expect("power-buffer add commits");
    let (local, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    let buffer = PowerBufferRef::new(segment, local);

    // Equals the mint.
    assert_eq!(
        listen.universe().power_buffer_generation(buffer),
        Some(generation.raw()),
        "generation read must equal the CommitResult mint",
    );
    // None for a missing segment / out-of-range slot.
    assert_eq!(
        listen
            .universe()
            .power_buffer_generation(PowerBufferRef::new(SegmentId::new(9999, 0), local)),
        None,
        "missing segment must read None",
    );
    assert_eq!(
        listen
            .universe()
            .power_buffer_generation(PowerBufferRef::new(segment, PowerBufferId::new(9999))),
        None,
        "out-of-range slot must read None",
    );

    // Remove the buffer; the accessor is liveness-blind, so the tombstoned
    // (not-yet-reused) slot still reports its retained generation.
    let mut rm = SegmentMutationBatch::new();
    rm.remove_power_buffer(local);
    listen
        .commit_segment_batch(segment, rm)
        .expect("segment present")
        .expect("power-buffer remove commits");
    assert_eq!(
        listen.universe().power_buffer_generation(buffer),
        Some(generation.raw()),
        "liveness-blind: a tombstoned slot keeps its retained generation",
    );

    // Re-add: the free-list reuses the lowest freed slot with a bumped
    // generation, and the accessor tracks it.
    let mut re = SegmentMutationBatch::new();
    re.add_power_buffer(100_000, 1_000);
    let cr2 = listen
        .commit_segment_batch(segment, re)
        .expect("segment present")
        .expect("power-buffer re-add commits");
    let (local2, generation2) =
        cr2.added_power_buffers[0].expect("power-buffer adds are infallible");
    assert_eq!(local2, local, "free-list reuses the tombstoned slot");
    assert_ne!(
        generation2.raw(),
        generation.raw(),
        "generation must bump on slot reuse (the wire-ABA gate)",
    );
    assert_eq!(
        listen
            .universe()
            .power_buffer_generation(PowerBufferRef::new(segment, local2)),
        Some(generation2.raw()),
        "generation read must track the reused slot's bumped generation",
    );
}

/// The no-cache-sync claim: after a **direct** `ListenHost::attach_power_buffer`
/// (no explicit sync call), the client-side `PowerBufferCacheEntry` reflects a
/// charging buffer within a tick — `PowerBufferCacheEntry` is sync-every-tick,
/// so the tick's own `sync_power_buffers` observes the new attachment.
#[test]
fn power_buffer_render_cache_reflects_direct_attach_without_explicit_sync() {
    use factory_client::RenderTick;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;

    let mut listen = ListenHost::new();
    let world = WorldId(0);
    let node = listen.add_power_node(world);
    let pg = listen.add_passive_generator(world, 1_000_000);
    listen.attach_passive_generator(pg, node).unwrap();
    let segment = listen.add_segment(world, empty_segment()).unwrap();

    const CAP: u32 = 100_000;
    let mut batch = SegmentMutationBatch::new();
    batch.add_power_buffer(CAP, 1_000);
    let cr = listen
        .commit_segment_batch(segment, batch)
        .expect("segment present")
        .expect("power-buffer add commits");
    let (local, generation) = cr.added_power_buffers[0].expect("power-buffer adds are infallible");
    let buffer = PowerBufferRef::new(segment, local);

    // Opt the buffer into the client render cache, then attach directly — no
    // explicit `sync_*` call anywhere in this flow.
    listen
        .services_mut()
        .set_observed_power_buffers(segment, &[local]);
    listen
        .attach_power_buffer(buffer, generation.raw(), node)
        .expect("direct attach succeeds");

    // A single tick: `sync_power_buffers` runs every tick, so one advance both
    // charges the freshly attached buffer and syncs the cache entry — matching
    // the "within a tick" claim under test.
    listen.tick(vec![]);

    let render = listen.render_view();
    let cache = render
        .power_buffer_cache(segment)
        .expect("observed power-buffer cache present");
    let entry = cache.get(local).expect("observed buffer entry present");
    // The entry synced from the segment (capacity mirrors the added buffer).
    assert_eq!(
        entry.capacity(),
        CAP,
        "the cache entry synced during the tick (capacity mirrors the buffer)",
    );
    // And it reflects charging: the synced charge is non-zero. Were the attach
    // a no-op (buffer detached), the buffer would never charge and this reads 0.
    let synced = RenderTick::at_tick(entry.sync_tick());
    assert!(
        entry.charge(synced) > 0.0,
        "render cache reflects a charging buffer within a tick, no explicit sync",
    );
}
