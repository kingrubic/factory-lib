//! Upper-layer-intercept integration test.
//!
//! Proves the construction-drone scenario: the upper game layer can
//! defer a placement via [`ListenHost::schedule_server_mutation`],
//! broadcasting the resulting `MutationScheduled` with a server-
//! allocated handle, and the client's follow-up batch can reference
//! that handle via `PendingInScheduled` — all without any
//! `handle_bindings` / alias machinery. This is the load-bearing proof
//! that removing the client-picked handle namespace preserved the
//! motivating upper-layer-intercept use case.

use factory_client::SlotLimitConfig;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::world::mutation::{
    BeltEndpointRef, BufferedNodeRef, ConnectionTarget, PendingEdgeSpec,
};
use factory_client::factory_core::world::{FactorySpec, segment::Segment};
use factory_client::factory_types::PowerRole;
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_protocol::mutation::{MutationOp, MutationRequest};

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

/// End-to-end construction-drone flow:
///
/// 1. Upper layer defers a factory placement via
///    [`ListenHost::schedule_server_mutation`] — server allocates
///    `h_server` and broadcasts `MutationScheduled { origin: Server }`.
/// 2. Client submits a second batch: `AddEdge` whose source endpoint
///    is `ScheduledFactory { handle: h_server, op_index: 0 }`, citing
///    the handle it learned from the broadcast.
/// 3. Tick forward; both the server-origin `AddFactory` and the
///    client-origin `AddEdge` apply cleanly with no op failures —
///    proving the cross-batch ref resolves against `h_server`'s
///    IdMappings without any `handle_bindings` / alias plumbing.
#[test]
fn upper_layer_intercept_cross_batch_ref_resolves_without_bindings() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    // Step 1: upper layer defers via `schedule_server_mutation` with
    // a 2-tick delay. Server allocates `h_server`; the broadcast is
    // delivered through the listen-host's translator.
    let (h_server, _schedule_events) = listen
        .schedule_server_mutation(
            listen.sole_world().unwrap(),
            segment_id,
            vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 1, cfg),
            }],
            vec![None],
            2, // delay
        )
        .expect("schedule_server_mutation succeeds");

    // Step 2: drain ticks until `h_server` applies. In a real game
    // with networked clients this mirrors "wait for broadcast RTT
    // before submitting the follow-up batch"; in the listen-host
    // loopback we tick locally.
    let mut saw_factory_apply = false;
    for _ in 0..5 {
        let events = listen.tick(vec![]);
        for ev in &events {
            if let LocalClientEvent::MutationApplied(applied) = ev
                && applied.handle == h_server
            {
                assert!(
                    applied.operation_failures.is_empty(),
                    "server-origin AddFactory should apply cleanly; got \
                     failures: {:?}",
                    applied.operation_failures
                );
                saw_factory_apply = true;
            }
        }
        if saw_factory_apply {
            break;
        }
    }
    assert!(
        saw_factory_apply,
        "server-origin AddFactory must apply within the window"
    );

    // Step 3: client submits batch 2 — `AddEdge` whose source endpoint
    // cites `h_server`'s factory via `PendingInScheduled`. Apply tick
    // is `current + floor` (default 1), strictly later than
    // `h_server`'s apply tick, so the resolver finds `h_server`'s
    // IdMappings in handle_mappings when batch 2 applies. The same
    // `tick()` that submits batch 2 also drives the apply because
    // input processing runs before `force_tick` — capture its events.
    let batch2_request_id = 42u64;
    let mut all_events = listen.tick(vec![LocalClientRequest::Mutation(MutationRequest {
        request_id: batch2_request_id,
        segment_id,
        operations: vec![MutationOp::AddEdge {
            spec: PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                    node: BufferedNodeRef::ScheduledFactory {
                        handle: h_server,
                        op_index: 0,
                    },
                    index: 0,
                }),
                to: BeltEndpointRef::Dangling,
                belt_length: 128,
                belt_speed: 1,
            },
        }],
        operation_metadata: vec![None],
    })]);

    // Drain additional ticks if batch 2 didn't apply on the submit tick
    // (defensive — the default floor makes this path rare but not
    // impossible under a non-default min_apply_latency).
    let mut saw_edge_apply = all_events.iter().any(|ev| {
        matches!(
            ev,
            LocalClientEvent::MutationApplied(applied)
                if applied.request_id == batch2_request_id
        )
    });
    for _ in 0..5 {
        if saw_edge_apply {
            break;
        }
        let events = listen.tick(vec![]);
        saw_edge_apply |= events.iter().any(|ev| {
            matches!(
                ev,
                LocalClientEvent::MutationApplied(applied)
                    if applied.request_id == batch2_request_id
            )
        });
        all_events.extend(events);
    }

    let edge_apply = all_events.iter().find_map(|ev| match ev {
        LocalClientEvent::MutationApplied(applied) if applied.request_id == batch2_request_id => {
            Some(applied)
        }
        _ => None,
    });
    if let Some(applied) = edge_apply {
        assert!(
            applied.operation_failures.is_empty(),
            "client-origin AddEdge referencing PendingInScheduled should \
             resolve without bindings; got failures: {:?}",
            applied.operation_failures
        );
        assert!(
            !applied.id_mappings.belts.is_empty(),
            "AddEdge must produce a belt mapping; got {:?}",
            applied.id_mappings
        );
    }

    assert!(
        saw_edge_apply,
        "client-origin AddEdge referencing the server-allocated handle \
         must apply cleanly — proof the cross-batch ref resolves with \
         server-only handle allocation (no handle_bindings / alias map)"
    );
}
