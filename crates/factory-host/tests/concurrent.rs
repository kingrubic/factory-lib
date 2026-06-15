//! Integration tests for `ConcurrentListenHost` (the MT wrapper).
//!
//! Verifies the wrapper's correctness — `from_inner` / `into_inner`
//! round-trip preserves state, MT and single-threaded execution
//! produce identical state hashes (determinism), and the lock
//! structure permits the documented concurrency pattern (sim thread
//! advances ticks while a render thread reads via `render_view`).
//!
//! Latency-sensitive assertions (render isn't blocked during
//! `tick_sim`) are deliberately omitted from this initial cut —
//! they're flaky on shared-CI runners. The determinism check covers
//! the contract that matters: MT mode behaves identically to single
//! mode under the same input sequence.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use factory_client::SlotLimitConfig;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::world::{FactorySpec, segment::Segment};
use factory_client::factory_types::{FactoryId, PowerRole, SegmentId, WorldId};
use factory_host::ListenHost;
use factory_host::concurrent::ConcurrentListenHost;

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

/// Builds a listen-host with a single segment containing one factory
/// observed for cache tracking. The factory is unpowered and idle, so
/// ticks advance the universe tick counter without producing item-flow
/// changes — keeps the test deterministic without needing to thread
/// time-dependent inputs.
fn build_test_host() -> (ListenHost, SegmentId) {
    let mut listen = ListenHost::new();
    let cfg = listen.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world = WorldId(0);
    let segment_id = listen.add_segment(world, empty_segment()).unwrap();

    // Add a factory directly via the loopback so we have something
    // observable. The mutation is scheduled (applies after
    // `min_apply_latency` ticks); this test exercises wrap/unwrap state
    // preservation, not the apply, so a single tick is enough.
    use factory_protocol::mutation::{SegmentMutationRequest, SegmentOp};
    let request = SegmentMutationRequest {
        request_id: 1,
        segment_id,
        operations: vec![SegmentOp::AddFactory {
            spec: FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg),
        }],
    };
    let _events = listen.tick(vec![factory_host::LocalClientRequest::Mutation(request)]);

    listen
        .services_mut()
        .set_observed_factories(segment_id, &[FactoryId::new(0)]);
    (listen, segment_id)
}

#[test]
fn from_inner_into_inner_round_trip_preserves_state() {
    let (host, segment_id) = build_test_host();

    let pre_tick = host.universe().current_tick();
    let pre_segments = host.universe().segment_ids().count();
    let pre_observed = host
        .client()
        .services()
        .observed_factories(segment_id)
        .map(|s| s.to_vec())
        .unwrap_or_default();

    let wrapped = ConcurrentListenHost::from_inner(host);
    let unwrapped = wrapped.into_inner();

    assert_eq!(unwrapped.universe().current_tick(), pre_tick);
    assert_eq!(
        unwrapped.universe().segment_ids().count(),
        pre_segments,
        "segment count preserved across wrap/unwrap"
    );
    assert_eq!(
        unwrapped
            .client()
            .services()
            .observed_factories(segment_id)
            .map(|s| s.to_vec())
            .unwrap_or_default(),
        pre_observed,
        "observation set preserved across wrap/unwrap"
    );
}

#[test]
fn concurrent_tick_matches_single_threaded_state_hash() {
    // Build two identical hosts. Drive one through the bare
    // single-threaded API and the other through the concurrent
    // wrapper's `tick(...)`. After the same sequence of ticks, the
    // universe state hashes must match — concurrency is a wrapping
    // concern, not a determinism concern.
    let (mut host_single, _) = build_test_host();
    let (host_concurrent, _) = build_test_host();
    let host_concurrent = ConcurrentListenHost::from_inner(host_concurrent);

    for _ in 0..32 {
        let _ = host_single.tick(vec![]);
        let _ = host_concurrent.tick(vec![]);
    }

    let single_hash = host_single.spatial().state_hash(host_single.universe());
    // Reach into the wrapper's universe via lock_sim; we hold the lock
    // only briefly to grab the hash.
    let concurrent_hash = {
        let sim = host_concurrent.lock_sim();
        sim.spatial().state_hash(sim.universe())
    };
    assert_eq!(
        single_hash, concurrent_hash,
        "wrapped and bare ListenHost must produce identical state hashes \
         under the same input sequence"
    );
}

#[test]
fn render_thread_can_read_while_sim_thread_ticks() {
    // Verifies the lock structure permits the canonical use pattern:
    // sim thread runs ticks under one lock; render thread reads
    // `render_view()` under another. The render thread's reads succeed
    // and don't deadlock against the sim thread's ticks.
    let (host, segment_id) = build_test_host();
    let host = Arc::new(ConcurrentListenHost::from_inner(host));
    let stop = Arc::new(AtomicBool::new(false));

    let sim_handle = {
        let host = Arc::clone(&host);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            for _ in 0..100 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let _ = host.tick(vec![]);
            }
        })
    };

    let render_handle = {
        let host = Arc::clone(&host);
        thread::spawn(move || {
            let mut reads = 0u32;
            for _ in 0..200 {
                let guard = host.render_view();
                let view = guard.view();
                // Dereference the cache to confirm read access works.
                if view.factory_cache(segment_id).is_some() {
                    reads += 1;
                }
                drop(guard);
                thread::yield_now();
            }
            reads
        })
    };

    sim_handle.join().expect("sim thread panicked");
    let reads = render_handle.join().expect("render thread panicked");
    stop.store(true, Ordering::Relaxed);

    // Render thread completed all iterations and saw a populated
    // factory cache for the observed segment.
    assert!(
        reads > 0,
        "render thread should have observed the factory cache at least once"
    );
}

#[test]
fn observation_can_be_mutated_from_another_thread() {
    // The wrapper's `with_observation` takes the services-write lock
    // briefly. Verify it can fire from a non-sim thread without
    // contending with sim-thread ticks running in parallel.
    let (host, segment_id) = build_test_host();
    let host = Arc::new(ConcurrentListenHost::from_inner(host));
    let stop = Arc::new(AtomicBool::new(false));

    let sim_handle = {
        let host = Arc::clone(&host);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            for _ in 0..50 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let _ = host.tick(vec![]);
            }
        })
    };

    // From the test thread, change observation a few times while sim
    // is running. Each call takes both locks briefly.
    for _ in 0..10 {
        host.with_observation(WorldId(0), |obs| {
            obs.set_observed_factories(segment_id, &[FactoryId::new(0)]);
        })
        .expect("WorldId(0) must exist");
        thread::yield_now();
    }

    sim_handle.join().expect("sim thread panicked");
    stop.store(true, Ordering::Relaxed);
}
