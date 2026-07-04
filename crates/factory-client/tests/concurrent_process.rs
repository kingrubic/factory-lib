//! Integration tests for `ConcurrentNetworkedClient::process`.
//!
//! Validates that the wrapper's `process(ClientInput)` produces the
//! same observable behaviour as the bare `NetworkedClient::process`
//! across every variant — same outputs, same `state_hash` after each
//! call. Also asserts the lock cadence: services-write is **not** held
//! across the long-phase `ReceiveTick` sim or its post-sync wire
//! bookkeeping.
//!
//! Latency-sensitive timing assertions are intentionally omitted in
//! favour of deterministic ordering tests (see
//! `process_receive_tick_releases_services_during_sim_phase`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use factory_client::concurrent::ConcurrentNetworkedClient;
use factory_client::factory_spatial::GlobalPosition;
use factory_client::factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode, WorldId,
};
use factory_client::{ClientInput, ClientOutput, NetworkedClient};
use factory_drone::{FlightDirection, FlightInfo};
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentIdMappings, SegmentMutationErrorKind, SegmentMutationRejected,
};

/// Builds a clean `NetworkedClient` in `Running` state with a single
/// (default) world. Empty universe — ticks advance the counter without
/// running any segment work, which keeps both `bare` and `wrapped`
/// state hashes deterministic and equal.
fn build_running_client() -> NetworkedClient {
    NetworkedClient::new_standalone()
}

fn sole_world(_client: &NetworkedClient) -> WorldId {
    // `NetworkedClient::new_standalone()` auto-allocates a single starting
    // world at `WorldId(0)`.
    WorldId(0)
}

/// Runs `input` against both a bare client and a wrapper built from a
/// fresh clone-equivalent. Asserts the output `Vec`s and the post-call
/// `state_hash`es match.
///
/// Each variant runs in its own pair of clients (rather than sequencing
/// inputs against shared state) to keep the assertion local.
fn assert_dispatch_matches(input_factory: impl Fn() -> ClientInput) {
    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());

    let bare_out = bare.process(input_factory());
    let wrapped_out = wrapped.process(input_factory());

    assert_eq!(
        format!("{bare_out:?}"),
        format!("{wrapped_out:?}"),
        "outputs differ between bare and wrapped"
    );

    let bare_hash = bare.spatial().state_hash(bare.universe());
    let wrapped_inner = wrapped.into_inner();
    let wrapped_hash = wrapped_inner.spatial().state_hash(wrapped_inner.universe());
    assert_eq!(
        bare_hash, wrapped_hash,
        "state_hash differs between bare and wrapped after dispatch"
    );
}

#[test]
fn process_receive_tick_clean_matches_bare() {
    assert_dispatch_matches(|| ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });
}

#[test]
fn process_receive_tick_checksum_match_no_resync() {
    // Predict the post-tick *per-world* state hash using a throw-away
    // client, then send that as the server checksum to both bare and
    // wrapper. Matching checksum → no RequestResync.
    //
    // The wire protocol carries `(WorldId, u64)` tuples whose `u64` is
    // the per-world `World::state_hash`, NOT the universe-wide hash.
    // The client compares against `Universe::world_state_hash(world_id)`
    // (`crates/factory-client/src/lib.rs`'s desync-detection block).
    // Pre-d7f12f5 the protocol carried a single universe-wide hash, so
    // an earlier draft of this test sent `universe().state_hash()` and
    // happened to be right; after the per-world rework that value is no
    // longer the right comparand.
    let mut probe = build_running_client();
    let world = sole_world(&probe);
    let _ = probe.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });
    let post_tick_hash = probe
        .universe()
        .world_state_hash(world)
        .expect("standalone client auto-allocates the sole world");
    let checksums: Arc<[(WorldId, u64)]> = Arc::from(vec![(world, post_tick_hash)]);

    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());

    let bare_out = bare.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::clone(&checksums),
    });
    let wrapped_out = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::clone(&checksums),
    });

    assert_eq!(format!("{bare_out:?}"), format!("{wrapped_out:?}"));
    assert!(
        !bare_out
            .iter()
            .any(|o| matches!(o, ClientOutput::RequestResync { .. }))
    );
    assert!(
        !wrapped_out
            .iter()
            .any(|o| matches!(o, ClientOutput::RequestResync { .. }))
    );
    // Both should emit SendTickAck since not awaiting_resync.
    assert!(
        bare_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
    );
    assert!(
        wrapped_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
    );
}

#[test]
fn process_receive_tick_checksum_mismatch_emits_resync() {
    // Send a deliberately wrong checksum for the world; both clients
    // must emit RequestResync from the post-sync phase. This proves
    // the post-sync wire bookkeeping survives the wrapper's split.
    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());
    let world = sole_world(&bare);

    let bogus_checksum: u64 = 0xDEAD_BEEF_DEAD_BEEF;
    let checksums: Arc<[(WorldId, u64)]> = Arc::from(vec![(world, bogus_checksum)]);

    let bare_out = bare.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::clone(&checksums),
    });
    let wrapped_out = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: checksums,
    });

    assert!(
        bare_out
            .iter()
            .any(|o| matches!(o, ClientOutput::RequestResync { .. })),
        "bare client should emit RequestResync on checksum mismatch"
    );
    assert!(
        wrapped_out
            .iter()
            .any(|o| matches!(o, ClientOutput::RequestResync { .. })),
        "wrapped client should emit RequestResync on checksum mismatch"
    );
    // Both should NOT emit SendTickAck while a resync is in flight.
    assert!(
        !bare_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
    );
    assert!(
        !wrapped_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
    );
    assert_eq!(format!("{bare_out:?}"), format!("{wrapped_out:?}"));
}

#[test]
fn process_receive_tick_emits_mutation_applied() {
    // Send a non-empty segment_mutations_applied; both clients must emit a
    // SegmentMutationApplied output for each entry. Verifies the post-sync
    // emission survives the split.
    let applied = AppliedSegmentMutation {
        request_id: 0,
        handle: ScheduledMutationHandle(123),
        segment_id: factory_client::factory_types::SegmentId::new(0, 0),
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };

    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());

    let bare_out = bare.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from(vec![applied.clone()]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });
    let wrapped_out = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });

    assert!(
        bare_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SegmentMutationApplied(_)))
    );
    assert!(
        wrapped_out
            .iter()
            .any(|o| matches!(o, ClientOutput::SegmentMutationApplied(_)))
    );
    assert_eq!(format!("{bare_out:?}"), format!("{wrapped_out:?}"));
}

#[test]
fn process_receive_universe_context_resets_state() {
    // The
    // resync stream sends ReceiveUniverseContext first; both bare
    // and wrapped clients apply identically.
    let bare_initial = build_running_client();
    let context = bare_initial.universe().universe_context_snapshot();

    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());

    let _ = bare.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(context.clone()),
    });
    let _ = wrapped.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(context),
    });

    let wrapped_inner = wrapped.into_inner();
    assert_eq!(
        bare.spatial().state_hash(bare.universe()),
        wrapped_inner.spatial().state_hash(wrapped_inner.universe()),
        "bare and concurrent apply paths must produce identical universe state",
    );
}

#[test]
fn process_disconnected_clears_session_state() {
    assert_dispatch_matches(|| ClientInput::Disconnected);
}

#[test]
fn process_mutation_rejected_dispatches() {
    assert_dispatch_matches(|| {
        ClientInput::ReceiveSegmentMutationRejected(SegmentMutationRejected {
            request_id: 999,
            error: SegmentMutationErrorKind::SegmentNotAssigned,
        })
    });
}

#[test]
fn process_receive_tick_releases_services_during_sim_phase() {
    // Deterministic ordering test: a separate thread acquires
    // services.write() (via lock_services_write) just BEFORE the sim
    // thread fires process(ReceiveTick). The sim phase runs without
    // services-write contention because the sim phase doesn't touch
    // services. The sync window briefly waits for services-write to
    // free, then proceeds.
    //
    // To make this deterministic without racing, we hold the
    // services-write guard for a known interval, drop it, then sim
    // ticks should complete cleanly. The presence of the guard during
    // the sim phase doesn't deadlock — that's the property under test.
    let wrapped = Arc::new(ConcurrentNetworkedClient::from_inner(build_running_client()));

    let writer_done = Arc::new(AtomicBool::new(false));
    let writer_done_clone = Arc::clone(&writer_done);
    let wrapped_clone = Arc::clone(&wrapped);

    // Spawn a thread that holds services-write briefly. While this
    // guard is held, the wrapper's sim phase is free to run (no
    // services contention) but the sync phase will block waiting for
    // the guard to drop.
    let writer = thread::spawn(move || {
        let _guard = wrapped_clone.lock_services_write();
        thread::sleep(Duration::from_millis(50));
        writer_done_clone.store(true, Ordering::SeqCst);
        // _guard drops here, releasing services-write
    });

    // Give the writer thread a moment to grab services-write before
    // we start ticking.
    thread::sleep(Duration::from_millis(10));

    // process(ReceiveTick) on the main thread. The sim phase runs
    // first under sim-only (no services contention), then the sync
    // phase blocks until the writer drops, then post-sync runs.
    // No deadlock: sim mutex is independent from services lock.
    let outputs = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });

    writer.join().unwrap();
    assert!(writer_done.load(Ordering::SeqCst), "writer never released");
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::TickCompleted { .. }))
    );
}

#[test]
fn process_receive_tick_can_run_concurrently_with_render_reads() {
    // A render thread should be able to take services.read() guards
    // continuously while the sim thread runs process(ReceiveTick).
    // The only blocking window is the brief sync-render-caches phase
    // nested inside process — and even then, render reads only block
    // for a brief moment, not for the entire tick.
    let wrapped = Arc::new(ConcurrentNetworkedClient::from_inner(build_running_client()));
    let stop = Arc::new(AtomicBool::new(false));

    let stop_clone = Arc::clone(&stop);
    let render_clone = Arc::clone(&wrapped);
    let render = thread::spawn(move || {
        let mut reads = 0u32;
        while !stop_clone.load(Ordering::Relaxed) {
            let _view = render_clone.render_view();
            reads += 1;
        }
        reads
    });

    // Run several process(ReceiveTick) calls — each holds the sim
    // mutex but shouldn't permanently exclude render reads.
    for tick in 1..=20 {
        let outputs = wrapped.process(ClientInput::ReceiveTick {
            tick,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: Arc::from(Vec::new()),
        });
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::TickCompleted { .. }))
        );
    }

    stop.store(true, Ordering::Relaxed);
    let read_count = render.join().unwrap();
    assert!(
        read_count > 0,
        "render thread never observed a free services-read window"
    );
}

/// A far-future flight so no per-tick cleanup sweep removes it mid-test.
fn far_future_flight() -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(0),
        request_id: RequestId::new(0, 0, 0),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(SegmentId::new(0, 0), SlotBankId::new(0)),
        dst: SlotBankRef::new(SegmentId::new(1, 0), SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 0,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 0,
        dispatch_tick: 1000,
        dst_arrival_tick: 1010,
        return_tick: 1020,
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

#[test]
fn render_thread_iterates_flights_while_sim_ticks() {
    // A render thread iterating the flight projection via services-read must
    // run concurrently with sim ticks — it never takes the sim lock (the
    // coupling the three-phase split exists to prevent).
    let mut client = build_running_client();
    client
        .spatial_mut()
        .upsert_active_flight(far_future_flight());
    let wrapped = Arc::new(ConcurrentNetworkedClient::from_inner(client));
    // Publish the projection into the services half.
    let _ = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });

    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    let render_clone = Arc::clone(&wrapped);
    let render = thread::spawn(move || {
        let mut saw_flight = 0u32;
        while !stop_clone.load(Ordering::Relaxed) {
            let guard = render_clone.render_view();
            let view = guard.view();
            saw_flight += view.active_flights().count() as u32;
        }
        saw_flight
    });

    // The far-future flight persists across every tick, so a render read that
    // races the sim phase still observes it.
    for tick in 2..=30 {
        let _ = wrapped.process(ClientInput::ReceiveTick {
            tick,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: Arc::from(Vec::new()),
        });
    }

    stop.store(true, Ordering::Relaxed);
    let saw = render.join().unwrap();
    assert!(
        saw > 0,
        "render thread never observed the projected flight via services-read",
    );
}

#[test]
fn process_disconnected_then_tick_is_no_op() {
    // After Disconnected, state is no longer Running; subsequent
    // ReceiveTick must early-exit with empty outputs on both bare and
    // wrapper. This pins the outer-guard parity.
    let mut bare = build_running_client();
    let wrapped = ConcurrentNetworkedClient::from_inner(build_running_client());

    let _ = bare.process(ClientInput::Disconnected);
    let _ = wrapped.process(ClientInput::Disconnected);

    let bare_out = bare.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });
    let wrapped_out = wrapped.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    });

    assert!(bare_out.is_empty());
    assert!(wrapped_out.is_empty());
}

// Compile-time sanity: the wrapper's process accepts a `&self` and the
// types it needs are public — so the wrapper can be shared via `Arc`
// and `process` invoked from any thread.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ConcurrentNetworkedClient>();
    fn _check_arc_use(c: Arc<ConcurrentNetworkedClient>) {
        let _ = c.process(ClientInput::Disconnected);
    }
};
