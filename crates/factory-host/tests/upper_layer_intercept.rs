//! Upper-layer-intercept integration test.
//!
//! Proves the construction-drone scenario: the upper game layer can
//! defer a placement via [`ListenHost::schedule_server_mutation`],
//! broadcasting the resulting `MutationScheduled` with a server-
//! allocated handle, and the client's follow-up batch can reference
//! that handle via `PendingInScheduled` while the deferred batch is
//! still pending. See `docs/claude/networking.md` for the cross-batch
//! resolver model.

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

/// Construction-drone flow in its realistic shape:
///
/// 1. Upper layer defers a factory placement via
///    [`ListenHost::schedule_server_mutation`] with a long delay
///    (drone travel time). Server allocates `h_server` and broadcasts
///    `MutationScheduled { origin: Server, apply_at_tick: T+8 }`.
/// 2. Client (mid-player-drag) submits batch 2 — `AddEdge` referencing
///    `h_server` via `PendingInScheduled` — *while batch 1 is still
///    Scheduled*. The min-apply-latency floor is set so batch 2's
///    `apply_at_tick` lands strictly after batch 1's.
/// 3. Both batches apply on different ticks. The cross-batch resolver
///    finds `h_server` in the server's handle index at batch 2's
///    apply tick and rewrites the ref to the real `FactoryId`.
///
/// Distinguished from "wait for batch 1 to apply, then submit batch 2":
/// that simpler shape is functionally equivalent to in-batch refs and
/// would not catch a regression in the schedule→apply window
/// resolution path.
#[test]
fn upper_layer_intercept_cross_batch_ref_resolves_in_schedule_window() {
    // Floor=5 gives a wide submit→apply window: a mutation submitted
    // at tick T schedules at apply_at_tick T+5, so we can interleave a
    // pending batch 1 (longer delay) with a later-submitted batch 2.
    let mut listen = ListenHost::with_min_apply_latency(Some(5));
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = listen
        .add_segment(listen.sole_world().unwrap(), empty_segment())
        .unwrap();

    // Step 1: defer batch 1. delay=8 → apply_at_tick=8.
    let (h_server, _) = listen
        .schedule_server_mutation(
            listen.sole_world().unwrap(),
            segment_id,
            vec![MutationOp::AddFactory {
                spec: FactorySpec::without_recipe(PowerRole::None, 0, 1, cfg),
            }],
            vec![None],
            8,
        )
        .expect("schedule_server_mutation succeeds");

    // Advance 4 ticks. universe.current_tick=4. Batch 1 is still
    // Scheduled — its apply tick is 8, four ticks ahead. Asserting
    // this is the test invariant the rest of the assertions depend on.
    let mut all_events = Vec::new();
    for _ in 0..4 {
        all_events.extend(listen.tick(vec![]));
    }
    let factory_applied_pre = all_events
        .iter()
        .any(|ev| matches!(ev, LocalClientEvent::MutationApplied(a) if a.handle == h_server));
    assert!(
        !factory_applied_pre,
        "test invariant violated: batch 1 must still be Scheduled at the \
         moment batch 2 is submitted (current_tick should be < 8)",
    );

    // Step 2: submit batch 2 while h_server is still Scheduled. Floor=5
    // and current_tick=4 → batch 2 applies at tick 9, strictly after
    // batch 1's apply tick 8.
    let batch2_request_id = 42u64;
    let submit_events = listen.tick(vec![LocalClientRequest::Mutation(MutationRequest {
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
    all_events.extend(submit_events);

    // Step 3: drain ticks until batch 2 applies. universe.current_tick
    // is 5 after the submit tick; batch 1 fires at 8, batch 2 at 9.
    // Six more ticks is comfortably enough headroom.
    for _ in 0..6 {
        all_events.extend(listen.tick(vec![]));
    }

    // Verify batch 1 applied cleanly.
    let factory_apply = all_events
        .iter()
        .find_map(|ev| match ev {
            LocalClientEvent::MutationApplied(applied) if applied.handle == h_server => {
                Some(applied.as_ref())
            }
            _ => None,
        })
        .expect("batch 1 (server-origin AddFactory) must apply within the window");
    assert!(
        factory_apply.operation_failures.is_empty(),
        "server-origin AddFactory should apply cleanly; got failures: {:?}",
        factory_apply.operation_failures
    );

    // Verify batch 2 applied cleanly and produced the expected belt.
    let edge_apply = all_events
        .iter()
        .find_map(|ev| match ev {
            LocalClientEvent::MutationApplied(applied)
                if applied.request_id == batch2_request_id =>
            {
                Some(applied.as_ref())
            }
            _ => None,
        })
        .expect(
            "batch 2 (client-origin AddEdge) must apply within the window — \
             proof that PendingInScheduled resolves against an in-flight \
             handle once it transitions to Applied",
        );
    assert!(
        edge_apply.operation_failures.is_empty(),
        "AddEdge referencing in-flight h_server should resolve cleanly once \
         h_server applies; got failures: {:?}",
        edge_apply.operation_failures
    );
    assert!(
        !edge_apply.id_mappings.belts.is_empty(),
        "AddEdge must produce a belt mapping; got {:?}",
        edge_apply.id_mappings
    );
}
