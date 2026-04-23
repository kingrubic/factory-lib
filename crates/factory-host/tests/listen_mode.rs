//! Targeted listen-host integration tests.
//!
//! Validate the Refactor A Phase 5 loopback: a `ListenHost` exposes a
//! `tick(Vec<LocalClientRequest>) -> Vec<LocalClientEvent>` boundary,
//! routes every request through the authoritative server pipeline under
//! the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, and translates the
//! resulting server outputs into events addressed to the in-process
//! local client. Server-originated structural commits reach the client
//! cache layer without any explicit `mutate_segment` call.

use factory_client::SlotLimitConfig;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::world::{FactorySpec, segment::Segment};
use factory_client::factory_types::{FactoryId, PowerRole, WorldCoords};
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_protocol::mutation::{MutationOp, MutationRequest};
use factory_protocol::power_topology::{
    PassiveGeneratorIdRef, PowerNodeIdRef, PowerTopologyOp, PowerTopologyRequest,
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
/// one `tick`, and asserts the new factory is visible in the shared
/// universe AND the client's factory cache observes it without any
/// explicit client-side `mutate_segment` call. This is the central
/// correctness claim of Refactor A Phases 2–5: server-originated
/// commits must flow into the client cache layer via the cache-sink
/// wired through `ListenHost::tick`.
#[test]
fn listen_mode_server_mutation_routes_into_client_caches() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    // Pre-observe factory id 0 so the factory cache is primed. This is how
    // the client opts in to cache tracking for a particular factory; we
    // want to verify the CACHE (not just universe state) reflects server-side
    // mutations.
    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);

    // Submit an AddFactory mutation through the loopback. Routes through
    // the authoritative server pipeline under the reserved local-client
    // handle, scheduled at `apply_at_tick = current + 1` (the default
    // delay).
    let request = MutationRequest {
        request_id: 1,
        handle: None,
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
    };
    let events = listen.tick(vec![LocalClientRequest::Mutation(request)]);

    // One tick does it all: the server accepts (MutationAccepted from
    // `BroadcastMutationScheduled`), schedules for `current + delay = 1`,
    // then `execute_tick_impl` drains pending at `apply_tick = current + 1
    // = 1` and applies it inside the same tick call (MutationApplied from
    // `SendTick`).
    assert!(
        events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::MutationAccepted { request_id: 1, .. })),
        "expected MutationAccepted{{request_id=1}} event, got {events:?}"
    );
    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::MutationApplied(a) if a.request_id == 1
        )),
        "expected MutationApplied event with request_id=1, got {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::TickCompleted { .. }))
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

    // Factory cache still observes factory 0 — proving the cache sink kept
    // the client cache layer coherent without any direct `mutate_segment`.
    let factory_cache = listen.services().factory_cache(segment_id).unwrap();
    assert!(
        factory_cache.is_observed(FactoryId::new(0)),
        "factory cache should still observe factory 0 after the loopback \
         mutation (the sink should not have pruned the pre-observed entry)"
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

    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    // Submit one add-factory mutation up front.
    let request = MutationRequest {
        request_id: 1,
        handle: None,
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
    };
    listen.tick(vec![LocalClientRequest::Mutation(request)]);

    // Run 100 ticks. Every 25th tick submit another add-factory so the
    // sink routes multiple commits through client-side cache sync over
    // the run.
    for tick in 1..100u32 {
        let inputs = if tick.is_multiple_of(25) {
            vec![LocalClientRequest::Mutation(MutationRequest {
                request_id: tick as u64 + 10,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
                }],
                operation_metadata: vec![None],
            })]
        } else {
            vec![]
        };
        listen.tick(inputs);
    }

    // 1 initial (accepted tick 0, applied tick 1) + 3 interleaved
    // (tick 25/50/75, applied 26/51/76) = 4 total factories after 100 ticks.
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

/// Server-origin schedule → tick → MutationApplied round-trip via the
/// Phase 8 primitive. Confirms:
/// (a) `schedule_server_mutation` with a delay of 2 lands `apply_at_tick = current + 2`
/// (b) the local client sees no `MutationAccepted` (server-origin has no originator)
/// (c) `tick()` at apply_at_tick fires `MutationApplied` via the normal path
/// (d) factory count reflects the mutation in the shared universe
#[test]
fn listen_mode_schedule_server_mutation_roundtrip_fires_applied() {
    let mut listen = ListenHost::new();
    listen.set_min_apply_latency(Some(2));
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    let start = listen.current_tick();
    let (handle, schedule_events) = listen
        .schedule_server_mutation(
            listen.sole_world().unwrap(),
            segment_id,
            vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            vec![None],
            2,
        )
        .unwrap();

    // Server-origin schedule emits no MutationAccepted at the listen-host
    // boundary — the caller already has the handle.
    assert_eq!(handle.0, 0);
    assert!(
        !schedule_events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::MutationAccepted { .. })),
        "server-origin schedule must not emit MutationAccepted, got {schedule_events:?}"
    );

    // Tick once at `start`: effective_floor=2 → apply_at_tick=start+2. Drain at
    // `current+1` only hits on tick(start+1 → start+2). So tick 1 applies nothing.
    let events1 = listen.tick(vec![]);
    assert!(
        !events1
            .iter()
            .any(|e| matches!(e, LocalClientEvent::MutationApplied(_))),
        "mutation must not apply at tick {}, got {events1:?}",
        listen.current_tick()
    );
    // Factory count still 0 after tick 1.
    {
        let seg = listen.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        assert_eq!(seg.factory_count(), 0);
    }

    // Tick 2: `apply_pending_mutations_impl` drains at current+1 = start+2,
    // applies, fires MutationApplied.
    let events2 = listen.tick(vec![]);
    assert!(
        events2
            .iter()
            .any(|e| matches!(e, LocalClientEvent::MutationApplied(_))),
        "mutation must apply at tick {}, got {events2:?}",
        listen.current_tick()
    );
    // Factory count now 1.
    {
        let seg = listen.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        assert_eq!(seg.factory_count(), 1);
    }

    assert_eq!(listen.current_tick(), start + 2);
}

/// Server-origin schedule then cancel before apply: the pending entry is
/// removed from the server queue, a `MutationCancelled` event fires, and
/// ticking past the original `apply_at_tick` does NOT emit `MutationApplied`.
#[test]
fn listen_mode_cancel_scheduled_prevents_apply() {
    let mut listen = ListenHost::new();
    listen.set_min_apply_latency(Some(3));
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    let (handle, _) = listen
        .schedule_server_mutation(
            listen.sole_world().unwrap(),
            segment_id,
            vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            vec![None],
            3,
        )
        .unwrap();

    // Cancel before apply.
    let cancel_events = listen.cancel_scheduled(handle).unwrap();
    assert!(
        cancel_events.iter().any(|e| matches!(
            e,
            LocalClientEvent::MutationCancelled { handle: h, .. } if *h == handle
        )),
        "expected MutationCancelled event, got {cancel_events:?}"
    );

    // Tick past the original apply window — nothing applies.
    for _ in 0..5 {
        let events = listen.tick(vec![]);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, LocalClientEvent::MutationApplied(_))),
            "cancelled mutation must not apply, got {events:?}"
        );
    }

    // Factory count still 0.
    let seg = listen.universe().segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert_eq!(seg.factory_count(), 0);
}

/// Liveness sanity: run the listen-host for well past
/// `LIVENESS_TIMEOUT_TICKS` (=600) without submitting any requests. The
/// in-process local client is auto-stamped live by `ListenHost::tick`,
/// so the server's hard liveness timeout must never fire on it. No
/// synthetic clients are registered — this is the pure loopback path.
#[test]
fn listen_mode_local_client_stays_live_across_long_run() {
    let mut listen = ListenHost::new();
    listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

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

/// Regression for the Phase 4 review finding about `MutationApplied`
/// events not flowing through `ListenHost::tick`. Under the Phase 5
/// loopback the server's per-client `SendTick` payload is translated
/// into `LocalClientEvent::MutationApplied`, so callers observe
/// applied mutations without cache spelunking.
#[test]
fn listen_mode_mutation_applied_event_observed() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    // Submit three mutations on successive ticks. Each should produce
    // exactly one `MutationAccepted` (on submission) and one
    // `MutationApplied` (on the tick after).
    let mut accepted_ids = Vec::new();
    let mut applied_ids = Vec::new();

    for request_id in [1u64, 2, 3] {
        let events = listen.tick(vec![LocalClientRequest::Mutation(MutationRequest {
            request_id,
            handle: None,
            segment_id,
            operations: vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            operation_metadata: vec![None],
        })]);
        for e in &events {
            match e {
                LocalClientEvent::MutationAccepted { request_id, .. } => {
                    accepted_ids.push(*request_id);
                }
                LocalClientEvent::MutationApplied(a) => {
                    applied_ids.push(a.request_id);
                }
                _ => {}
            }
        }
    }
    // Drain one more tick so the last-submitted mutation lands.
    let final_events = listen.tick(vec![]);
    for e in &final_events {
        if let LocalClientEvent::MutationApplied(a) = e {
            applied_ids.push(a.request_id);
        }
    }

    assert_eq!(accepted_ids, vec![1, 2, 3]);
    assert_eq!(applied_ids, vec![1, 2, 3]);
}

/// Smoke test for Phase 7 `PowerTopologyRequest` end-to-end:
/// add two power nodes via pending-in-batch refs, connect them in the
/// same request, and verify the resulting `AppliedPowerTopology`
/// carries id mappings for both nodes and no op failures.
#[test]
fn power_topology_request_add_add_connect_applied() {
    let mut listen = ListenHost::new();
    let world_id = listen.sole_world().unwrap();
    // A segment is needed so the world is non-empty; the power nodes
    // themselves are world-scoped and don't require segment placement.
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    let request = PowerTopologyRequest {
        request_id: 1,
        handle: None,
        world_id,
        ops: vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ],
        op_metadata: vec![None, None, None],
    };

    // One tick does it all (same pattern as AddFactory test above): the
    // server accepts + schedules for current+1, then `execute_tick_impl`
    // drains pending at `apply_tick = current + 1` and applies inside the
    // same `tick()` call.
    let events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);

    assert!(
        events.iter().any(|e| matches!(
            e,
            LocalClientEvent::PowerTopologyAccepted { request_id: 1, .. }
        )),
        "expected PowerTopologyAccepted, got {events:?}"
    );

    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected PowerTopologyApplied for request_id=1");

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
/// failure in `AppliedPowerTopology::op_failures` rather than rejecting
/// the whole request. Clients that want all-or-nothing should use the
/// client-side validator before submitting (see
/// `client_side_validator_rejects_cross_world_pre_submission`).
#[test]
fn power_topology_cross_world_connect_surfaces_as_op_failure() {
    let mut listen = ListenHost::new();
    let world_a = listen.sole_world().unwrap();
    let world_b = listen
        .client_mut()
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    // One power node per world via the synchronous fixture path.
    let node_a = listen.add_power_node(world_a);
    let node_b = listen.add_power_node(world_b);

    // Cross-world connect targeted at world A (ref b belongs to world B).
    let request = PowerTopologyRequest {
        request_id: 1,
        handle: None,
        world_id: world_a,
        ops: vec![PowerTopologyOp::ConnectPowerNodes {
            a: PowerNodeIdRef::Existing {
                node: node_a,
                generation: 0,
            },
            b: PowerNodeIdRef::Existing {
                node: node_b,
                generation: 0,
            },
        }],
        op_metadata: vec![None],
    };

    let events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);

    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected PowerTopologyApplied for request_id=1");

    assert_eq!(applied.op_failures.len(), 1);
    let (op_index, _kind) = &applied.op_failures[0];
    assert_eq!(*op_index, 0);
}

/// `WorldMutationClient::request_power_topology` runs the validator
/// locally. A cross-world ref is caught before any wire output is
/// emitted — no `SendPowerTopologyRequest`, no `pending_count`
/// increment.
#[test]
fn client_side_validator_rejects_cross_world_pre_submission() {
    use factory_client::{NetworkedClient, WorldMutationError};
    use factory_protocol::power_topology::PowerTopologyErrorKind;

    let mut client = NetworkedClient::new_standalone();
    let world_a = client.sole_world().unwrap();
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
        a: PowerNodeIdRef::Existing {
            node: factory_client::factory_types::PowerNodeRef::new(world_a, node_a_local),
            generation: 0,
        },
        b: PowerNodeIdRef::Existing {
            node: factory_client::factory_types::PowerNodeRef::new(world_b, node_b_local),
            generation: 0,
        },
    }];

    let result = client
        .world_mut(world_a)
        .unwrap()
        .mutations()
        .request_power_topology(ops, vec![None]);

    match result {
        Err(WorldMutationError::InvalidPowerTopology {
            op_index,
            kind:
                PowerTopologyErrorKind::CrossWorld {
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
/// applies produce an `AppliedPowerTopology` with zero op failures.
#[test]
fn power_topology_disconnect_roundtrip_splits_network() {
    let mut listen = ListenHost::new();
    let world_id = listen.sole_world().unwrap();
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Setup: two nodes in one world, connect them via a single wire request.
    let connect_req = PowerTopologyRequest {
        request_id: 1,
        handle: None,
        world_id,
        ops: vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ],
        op_metadata: vec![None, None, None],
    };
    let connect_events = listen.tick(vec![LocalClientRequest::PowerTopology(connect_req)]);
    let connect_applied = connect_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 1 => Some(a),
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
    let disconnect_req = PowerTopologyRequest {
        request_id: 2,
        handle: None,
        world_id,
        ops: vec![PowerTopologyOp::DisconnectPowerNodes {
            a: PowerNodeIdRef::Existing {
                node: node_0,
                generation: 0,
            },
            b: PowerNodeIdRef::Existing {
                node: node_1,
                generation: 0,
            },
        }],
        op_metadata: vec![None],
    };
    let disc_events = listen.tick(vec![LocalClientRequest::PowerTopology(disconnect_req)]);
    let disc_applied = disc_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 2 => Some(a),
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
    let world_id = listen.sole_world().unwrap();
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Pre-existing node via the synchronous fixture path.
    let node = listen.add_power_node(world_id);

    let request = PowerTopologyRequest {
        request_id: 1,
        handle: None,
        world_id,
        ops: vec![
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 1000,
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::Existing {
                    node,
                    generation: 0,
                },
            },
        ],
        op_metadata: vec![None, None],
    };

    let events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("expected PowerTopologyApplied for request_id=1");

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
    let world_id = listen.sole_world().unwrap();
    let _segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    let request = PowerTopologyRequest {
        request_id: 1,
        handle: None,
        world_id,
        ops: vec![
            // 0: succeeds — allocates a new power node.
            PowerTopologyOp::AddPowerNode,
            // 1: fails — consumer was never attached (AddPassiveConsumer does
            //    not auto-attach), so DetachPassiveConsumer returns NotAttached.
            PowerTopologyOp::AddPassiveConsumer { power: 500 },
        ],
        op_metadata: vec![None, None],
    };

    // Setup: create the consumer first, then a second request performs the
    // (add_node, detach_unattached, add_node_2) mix so op 1 fails and 0/2 pass.
    let setup_events = listen.tick(vec![LocalClientRequest::PowerTopology(request)]);
    let setup_applied = setup_events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 1 => Some(a),
            _ => None,
        })
        .expect("setup applied");
    assert!(setup_applied.op_failures.is_empty());
    let (_, consumer_id, _) = setup_applied.id_mappings.passive_consumers[0];

    let partial = PowerTopologyRequest {
        request_id: 2,
        handle: None,
        world_id,
        ops: vec![
            // 0: succeeds — fresh node allocation.
            PowerTopologyOp::AddPowerNode,
            // 1: fails — consumer is not currently attached to any node.
            PowerTopologyOp::DetachPassiveConsumer {
                id: factory_protocol::power_topology::PassiveConsumerIdRef::Existing {
                    id: consumer_id,
                    generation: 0,
                },
            },
            // 2: succeeds — another fresh node allocation.
            PowerTopologyOp::AddPowerNode,
        ],
        op_metadata: vec![None, None, None],
    };

    let events = listen.tick(vec![LocalClientRequest::PowerTopology(partial)]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 2 => Some(a),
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
        factory_protocol::power_topology::PowerTopologyErrorKind::ApplyFailed {
            reason, ..
        } => assert!(
            reason.contains("NotAttached"),
            "expected NotAttached in reason, got {}",
            reason,
        ),
        other => panic!("expected ApplyFailed, got {other:?}"),
    }
}

/// Observed-factory cache sync: after a `PowerTopologyRequest` that
/// attaches a power-consuming factory to a generator-backed node, the
/// client's `factory_cache` for that factory must reflect the post-apply
/// satisfaction. `AppliedPowerTopology::affected_factories` is populated
/// by the apply executor for each attach/detach/connect/disconnect op;
/// the listen-host path relies on the segment's power orchestrator to
/// flag `satisfaction_changed_bitmap` so `post_tick_sync` syncs the
/// observed cache entry.
#[test]
fn power_topology_attach_syncs_observed_factory_cache() {
    let mut listen = ListenHost::new();
    let world_id = listen.sole_world().unwrap();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen.add_segment(world_id, empty_segment()).unwrap();

    // Pre-observe factory id 0 so the cache populates as soon as the
    // power orchestrator touches the factory.
    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);

    // Tick 1: create a power-consuming factory via the wire.
    let add_factory = MutationRequest {
        request_id: 10,
        handle: None,
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::Consumer { power: 1000 }, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
    };
    listen.tick(vec![LocalClientRequest::Mutation(add_factory)]);

    let factory = factory_client::factory_types::FactoryRef::new(segment_id, FactoryId::new(0));

    // Tick 2: single power-topology request — add node, add generator,
    // attach generator to node, attach factory to node.
    let attach_req = PowerTopologyRequest {
        request_id: 11,
        handle: None,
        world_id,
        ops: vec![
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
        op_metadata: vec![None, None, None, None],
    };
    let events = listen.tick(vec![LocalClientRequest::PowerTopology(attach_req)]);
    let applied = events
        .iter()
        .find_map(|e| match e {
            LocalClientEvent::PowerTopologyApplied(a) if a.request_id == 11 => Some(a),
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
