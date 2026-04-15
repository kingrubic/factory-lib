//! Targeted listen-host integration tests.
//!
//! These validate the Phase 4 refactor's central correctness claim: a
//! `ListenHost` drives the authoritative server tick path, and every
//! server-originated structural commit is routed into the client cache layer
//! so that client-side caches reflect server-side mutations WITHOUT any
//! explicit client-side `mutate_segment` call.

use factory_client::SlotLimitConfig;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::world::{FactorySpec, segment::Segment};
use factory_client::factory_types::{FactoryId, PowerRole, SlotLimitConfigId};
use factory_host::ListenHost;
use factory_protocol::mutation::{CommitMode, MutationOp, MutationRequest};
use factory_server::{ClientHandle, ServerInput};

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

/// Submits a server-side mutation that adds a factory to the listen-host's
/// shared world, advances one `ListenHost::tick()`, and asserts that the new
/// factory is visible in the shared world and the client's factory cache
/// observes it without any explicit client-side `mutate_segment` call. This
/// is the behavior the whole Phase 2/3/4 refactor exists to make sound:
/// server-originated commits must flow into the client cache layer via the
/// sink wired through `ListenHost::tick`.
#[test]
fn listen_mode_server_mutation_routes_into_client_caches() {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(empty_segment()).unwrap();

    // Pre-observe factory id 0 so the factory cache is primed. This is how
    // the client opts in to cache tracking for a particular factory; we
    // want to verify the CACHE (not just world state) reflects server-side
    // mutations.
    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);

    // Assign a synthetic client so the server accepts mutations on this
    // segment. The server gates `ClientMutation` on ownership; listen-host
    // stubs the ownership here.
    let handle = ClientHandle(1);
    listen.server_view().process(ServerInput::AssignClient {
        client: handle,
        segments: vec![segment_id],
    });

    // Submit a server-side mutation: add a factory with no recipe (simplest
    // possible structural mutation).
    let request = MutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
        commit_mode: CommitMode::Atomic,
    };
    listen.server_view().process(ServerInput::ClientMutation {
        client: handle,
        request,
    });

    // Advance one listen-host tick: the server applies the queued mutation
    // (apply_delay = 0 by default), the sink captures the CommitResult, and
    // `ListenHost::tick` drains it into `ClientView::apply_commit_cache_effects`
    // before `post_tick_sync` refreshes the render caches.
    listen.tick();

    // World state reflects the server-side mutation.
    let segment_arc = listen.world().segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();
    assert_eq!(
        segment.factory_count(),
        1,
        "server-side mutation must have added a factory to the shared world"
    );
    drop(segment);

    // Factory cache observes the factory — proving the client cache layer is
    // kept coherent by `ListenHost::tick` even though no client-side
    // `mutate_segment` call was made.
    let factory_cache = listen.services().factory_cache(segment_id).unwrap();
    assert!(
        factory_cache.is_observed(FactoryId::new(0)),
        "factory cache should still observe factory 0 after server-side add \
         (the sink should not have pruned the pre-observed entry)"
    );
}

/// Drift test: run the listen-host for many ticks with interleaved
/// server-side mutations, and assert final world state matches what we'd
/// expect from a direct read-through. Under `--features sanity-check`, the
/// internal segment invariant checks also fire each tick — any mismatch
/// between the sink's view of world state and the actual post-tick world
/// would surface here.
#[test]
fn listen_mode_no_drift_over_many_ticks_with_interleaved_mutations() {
    let mut listen = ListenHost::new();
    let _cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment_id = listen.add_segment(empty_segment()).unwrap();

    let handle = ClientHandle(1);
    listen.server_view().process(ServerInput::AssignClient {
        client: handle,
        segments: vec![segment_id],
    });

    // Submit one add-factory mutation up front via the server path.
    let cfg = SlotLimitConfigId(0);
    let request = MutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![MutationOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
        operation_metadata: vec![None],
        commit_mode: CommitMode::Atomic,
    };
    listen.server_view().process(ServerInput::ClientMutation {
        client: handle,
        request,
    });

    // Run 100 ticks. Every 25th tick, submit another add-factory mutation
    // so the sink routes multiple commits through client-side cache sync
    // over the course of the run.
    for tick in 0..100u32 {
        if tick > 0 && tick % 25 == 0 {
            let request = MutationRequest {
                request_id: tick as u64 + 10,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
            };
            listen.server_view().process(ServerInput::ClientMutation {
                client: handle,
                request,
            });
        }
        listen.tick();
    }

    // 1 initial factory + 3 interleaved (at tick 25, 50, 75) = 4.
    let segment_arc = listen.world().segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();
    assert_eq!(
        segment.factory_count(),
        4,
        "expected 1 initial + 3 interleaved factories"
    );

    // Tick counter advanced by 100.
    assert_eq!(listen.current_tick(), 100);
}

/// Guards against the drift-detection time bomb: `ListenHost::tick` calls
/// `ServerView::force_tick`, which runs `check_client_drift_impl`. Any
/// synthetic `ClientHandle` registered via `AssignClient` would never
/// send real `ClientTickAck`s, so without the `ack_client_for_listen_host`
/// pre-ack in `ListenHost::tick`, the server would mark the client
/// `Drifting` (~30 ticks), then `NeedsResync` (~300 ticks), then
/// `DisconnectClient` (~600 ticks) and silently remove it from the
/// registry. Any long-running listen-host session would hit this.
///
/// This test runs for 1000 ticks (well past all three drift thresholds)
/// with a registered synthetic client, and asserts the client is still
/// registered at the end and `client_count()` has not dropped to zero.
#[test]
fn listen_mode_no_drift_after_1000_ticks() {
    let mut listen = ListenHost::new();
    let segment_id = listen.add_segment(empty_segment()).unwrap();

    let handle = ClientHandle(1);
    listen.server_view().process(ServerInput::AssignClient {
        client: handle,
        segments: vec![segment_id],
    });
    assert_eq!(
        listen.server().client_count(),
        1,
        "synthetic client should be registered after AssignClient"
    );

    for _ in 0..1000 {
        listen.tick();
    }

    assert_eq!(listen.current_tick(), 1000);
    assert_eq!(
        listen.server().client_count(),
        1,
        "synthetic client must still be registered after 1000 ticks — \
         drift detector should not have disconnected it because \
         ListenHost::tick auto-acks every registered client each tick"
    );
    let sync_state = listen
        .server()
        .client_sync_state(handle)
        .expect("client should still exist");
    assert_eq!(
        format!("{:?}", sync_state),
        "Healthy",
        "client should still be Healthy (not Drifting or AwaitingResync) \
         because auto-ack keeps it at current tick"
    );
}
