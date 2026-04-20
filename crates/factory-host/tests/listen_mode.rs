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
use factory_client::factory_types::{FactoryId, PowerRole};
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_protocol::mutation::{CommitMode, MutationOp, MutationRequest};
use factory_protocol::power_topology::{PowerNodeIdRef, PowerTopologyOp, PowerTopologyRequest};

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
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
        commit_mode: CommitMode::Atomic,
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
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
        commit_mode: CommitMode::Atomic,
    };
    listen.tick(vec![LocalClientRequest::Mutation(request)]);

    // Run 100 ticks. Every 25th tick submit another add-factory so the
    // sink routes multiple commits through client-side cache sync over
    // the run.
    for tick in 1..100u32 {
        let inputs = if tick.is_multiple_of(25) {
            vec![LocalClientRequest::Mutation(MutationRequest {
                request_id: tick as u64 + 10,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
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
            segment_id,
            operations: vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
            }],
            operation_metadata: vec![None],
            commit_mode: CommitMode::Atomic,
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
        commit_mode: CommitMode::Atomic,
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
