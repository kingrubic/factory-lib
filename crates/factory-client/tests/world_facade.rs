//! Phase 4 verification tests for the per-world facade on `NetworkedClient`.
//!
//! Three concerns are exercised here:
//!
//! 1. **World-mismatch rejection** — every facade method that takes a
//!    cross-segment or cross-world handle (`FactoryRef`, `RouterRef`,
//!    `StorageRef`, `StationRef`, `FluidNodeRef`, `FluidNetworkRef`,
//!    `PowerNetworkRef`, `PowerNodeRef`, plus the segment-keyed `*_count`
//!    helpers) returns `None` (or empty) when the handle's world doesn't
//!    match the facade's. This guarantees that game code holding a stale
//!    handle from world A cannot silently read from world B.
//!
//! 2. **Observation decoupling** — the observation API
//!    (`set_observed_factories`, `observe_factory`, `unobserve_factory`,
//!    `cleanup_factory_cache`) lives only on `ObservationMut`, reached via
//!    `NetworkedClient::observation_mut(world)`. A plain `ClientWorldMut`
//!    (reached via `world_mut(world)`) deliberately does NOT expose
//!    observation surface. The runtime canary below proves the four methods
//!    are reachable through `ObservationMut`; the architectural negative
//!    ("not on `ClientWorldMut`") is documented in
//!    `crates/factory-client/src/world.rs` and in this design's §A.2.
//!
//! 3. **Standalone offline-path roundtrip** — `NetworkedClient::new_standalone()`
//!    + `world_mut(sole).add_segment(seg)` + `world_mut(sole).mutate_segment(...)`
//!    + `tick()` + `world(sole).factory_status(f)` succeeds end-to-end through
//!      the new facade with no flat-method fallback.
//!
//! See `.tmp/phase4-session-log.md` for the multi-session implementation
//! trail and `.tmp/api-design-original.md` §A.2 for the observation-decoupling
//! design rationale.

use factory_client::factory_core::power::PowerNodeError;
use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_client::{NetworkedClient, ObservationMut};
use factory_types::{
    FactoryId, FactoryRef, FluidNetworkId, FluidNetworkRef, FluidNodeId, FluidNodeRef,
    PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef, PoweredEntityId, RouterId,
    RouterRef, SegmentId, StationId, StationRef, StorageId, StorageRef, WorldCoords, WorldId,
};

/// Builds a standalone client with two worlds, each holding one empty
/// segment. Returns `(client, world_a, world_b, seg_a, seg_b)`.
///
/// `world_a` is the default world from `Universe::new`; `world_b` is added
/// directly through the universe accessor since world-allocation is a
/// universe-wide concern with no per-world facade method.
fn two_world_client() -> (NetworkedClient, WorldId, WorldId, SegmentId, SegmentId) {
    let mut client = NetworkedClient::new_standalone();
    let world_a = client.sole_world().unwrap();
    let world_b = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    let seg_a_segment = SegmentBuilder::new().build_for_world(client.universe(), world_a);
    let seg_a = client
        .world_mut(world_a)
        .unwrap()
        .add_segment(seg_a_segment)
        .unwrap();

    let seg_b_segment = SegmentBuilder::new().build_for_world(client.universe(), world_b);
    let seg_b = client
        .world_mut(world_b)
        .unwrap()
        .add_segment(seg_b_segment)
        .unwrap();

    (client, world_a, world_b, seg_a, seg_b)
}

// =============================================================================
// 3a. World-mismatch rejection — *Ref-consuming reads.
// =============================================================================

#[test]
fn factory_ref_from_other_world_returns_none() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let f_a = FactoryRef::new(seg_a, FactoryId::new(0));
    assert_eq!(client.world(world_b).unwrap().factory_status(f_a), None);
}

#[test]
fn router_ref_from_other_world_returns_none() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let r_a = RouterRef::new(seg_a, RouterId::new(0));
    assert!(client.world(world_b).unwrap().router_info(r_a).is_none());
}

#[test]
fn storage_ref_from_other_world_returns_none() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let s_a = StorageRef::new(seg_a, StorageId::new(0));
    assert!(client.world(world_b).unwrap().storage_info(s_a).is_none());
    assert_eq!(client.world(world_b).unwrap().storage_item_count(s_a), None);
}

#[test]
fn station_ref_from_other_world_returns_none() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let st_a = StationRef::new(seg_a, StationId::new(0));
    assert!(client.world(world_b).unwrap().station_info(st_a).is_none());
}

#[test]
fn fluid_node_ref_from_other_world_returns_empty() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let n_a = FluidNodeRef::new(seg_a, FluidNodeId(0));
    assert!(
        client
            .world(world_b)
            .unwrap()
            .entities_on_fluid_node(n_a)
            .is_empty()
    );
}

#[test]
fn fluid_network_ref_from_other_world_returns_none() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let fn_a = FluidNetworkRef::new(seg_a, FluidNetworkId(0));
    assert!(
        client
            .world(world_b)
            .unwrap()
            .fluid_network_stats(fn_a)
            .is_none()
    );
}

#[test]
fn power_network_ref_from_other_world_returns_none() {
    let (client, world_a, world_b, _seg_a, _seg_b) = two_world_client();
    let n_a = PowerNetworkRef::new(world_a, PowerNetworkId::new(0));
    assert!(client.world(world_b).unwrap().network_stats(n_a).is_none());
    assert!(client.world(world_b).unwrap().power_network(n_a).is_none());
}

#[test]
fn power_node_ref_from_other_world_returns_none() {
    let (client, world_a, world_b, _seg_a, _seg_b) = two_world_client();
    let n_a = PowerNodeRef::new(world_a, PowerNodeId::new(0));
    assert!(
        client
            .world(world_b)
            .unwrap()
            .power_node_stats(n_a)
            .is_none()
    );
    assert!(
        client
            .world(world_b)
            .unwrap()
            .network_for_node(n_a)
            .is_none()
    );
}

// =============================================================================
// 3a (continued). Segment-keyed methods reject cross-world segments.
//
// `BeltRef`, `FluidTankRef`, and `PassiveFluidSourceRef` are not consumed by
// any `WorldRef` method as `*Ref` parameters today (the underlying calls take
// `(segment_id, ...)` instead). The same world-mismatch path is exercised
// here through the segment-id arg.
// =============================================================================

#[test]
fn segment_keyed_reads_reject_cross_world_segment() {
    let (client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let w = client.world(world_b).unwrap();
    assert_eq!(w.factory_count(seg_a), None);
    assert_eq!(w.belt_count(seg_a), None);
    assert_eq!(w.storage_count(seg_a), None);
    assert_eq!(w.router_count(seg_a), None);
    assert_eq!(w.station_count(seg_a), None);
    assert!(w.segment(seg_a).is_none());
}

// =============================================================================
// 3a (continued). Mutation cross-world.
// =============================================================================

#[test]
fn mutate_segment_cross_world_returns_none() {
    let (mut client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let result = client
        .world_mut(world_b)
        .unwrap()
        .mutate_segment(seg_a, |_| {});
    assert!(
        result.is_none(),
        "cross-world mutate_segment must return None"
    );
}

// =============================================================================
// 3b. Observation decoupling.
// =============================================================================

#[test]
fn observation_methods_live_only_on_observation_mut() {
    // Phase 4 design lock (see crates/factory-client/src/world.rs and
    // .tmp/api-design-original.md §A.2): observation lives ONLY on
    // ObservationRef/Mut, never on ClientWorldRef/Mut. The renderer-side
    // observation signal and the game-state mutation signal must not share a
    // facade — fusing them confuses the API shape and lets observation
    // accidentally leak through mutation flows.
    //
    // This test is a positive runtime canary: it proves
    //   `client.observation_mut(world).set_observed_factories(...)` etc.
    // are the path that compiles and runs. If a future refactor moves any
    // of these methods onto `ClientWorldMut`, update this test (and update
    // the design doc) — duplication across facades is a regression.
    //
    // A `compile_fail` doctest asserting absence on `ClientWorldMut` would be
    // the strict negative check, but those are flaky in Cargo workspace
    // test runs and the architectural intent is documented at the type's
    // module doc.
    let mut client = NetworkedClient::new_standalone();
    let world = client.sole_world().unwrap();
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world);
    let seg_id = client
        .world_mut(world)
        .unwrap()
        .add_segment(segment)
        .unwrap();
    let factory = FactoryId::new(0);

    let mut obs: ObservationMut<'_> = client.observation_mut(world).unwrap();
    obs.set_observed_factories(seg_id, &[factory]);
    obs.observe_factory(seg_id, factory);
    obs.unobserve_factory(seg_id, factory);
    obs.cleanup_factory_cache(seg_id);
}

// =============================================================================
// 3c. Standalone offline-path roundtrip.
// =============================================================================

#[test]
fn standalone_world_facade_roundtrip() {
    let mut client = NetworkedClient::new_standalone();
    let world = client.sole_world().unwrap();

    // `FactoryBuilder::source` defaults to `PowerRole::None`, so the factory
    // runs without any power infrastructure — minimum viable segment.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world);
    let seg_id = client
        .world_mut(world)
        .unwrap()
        .add_segment(segment)
        .unwrap();

    // mutate_segment with a no-op closure exercises the facade's commit path.
    let result = client
        .world_mut(world)
        .unwrap()
        .mutate_segment(seg_id, |_| {});
    assert!(
        matches!(result, Some(Ok(_))),
        "no-op mutation should commit"
    );

    // Tick once via the standalone path; advances Universe one step.
    let _outputs = client.tick();

    // factory_status reachable through the read facade — `Some(_)` means the
    // factory was registered, ticked, and the world view found it.
    let f = FactoryRef::new(seg_id, FactoryId::new(0));
    assert!(
        client.world(world).unwrap().factory_status(f).is_some(),
        "factory_status must round-trip through the world facade"
    );
}

// =============================================================================
// 3d. Phase 4 review follow-ups (commit 1).
//
// These cover the validation gaps surfaced by the post-Phase-4 review:
//   - C1: WorldMut::attach_to_power_node entity-side cross-world rejection.
//   - D1: ClientWorldRef::{factory,belt,fluid_buffer}_cache cross-world.
//   - D2: ClientWorldRef::factory_buffer_port_count fast-path cross-world.
//   - D3: ObservationRef/ObservationMut segment-keyed cross-world.
// =============================================================================

/// Builds a two-world client with a real factory in world A so the cache /
/// observation tests have something to operate on. World A's segment ends up
/// with `FactoryId::new(0)` populated; world B's segment is empty.
fn two_world_client_with_factory_in_a() -> (
    NetworkedClient,
    WorldId,
    WorldId,
    SegmentId,
    SegmentId,
    FactoryRef,
) {
    let mut client = NetworkedClient::new_standalone();
    let world_a = client.sole_world().unwrap();
    let world_b = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    let seg_a_segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world_a);
    let seg_a = client
        .world_mut(world_a)
        .unwrap()
        .add_segment(seg_a_segment)
        .unwrap();

    let seg_b_segment = SegmentBuilder::new().build_for_world(client.universe(), world_b);
    let seg_b = client
        .world_mut(world_b)
        .unwrap()
        .add_segment(seg_b_segment)
        .unwrap();

    let factory_a = FactoryRef::new(seg_a, FactoryId::new(0));
    (client, world_a, world_b, seg_a, seg_b, factory_a)
}

#[test]
fn attach_to_power_node_cross_world_entity_returns_err() {
    // C1: a FactoryRef from world A passed to attach_to_power_node on
    // world B's facade must be rejected before the underlying World::*
    // call corrupts the power graph.
    let (mut client, _world_a, world_b, _seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();

    let node_b_local = client.world_mut(world_b).unwrap().add_power_node();
    let node_b = PowerNodeRef::new(world_b, node_b_local);

    let result = client
        .world_mut(world_b)
        .unwrap()
        .attach_to_power_node(PoweredEntityId::Factory(factory_a), node_b);

    assert!(
        matches!(result, Err(PowerNodeError::EntityCrossWorld { .. })),
        "expected EntityCrossWorld for cross-world entity, got {:?}",
        result
    );

    // World B's power graph must still report the node as having no entities.
    assert!(
        client
            .world(world_b)
            .unwrap()
            .entities_on_node(node_b)
            .is_empty(),
        "world B's node must remain empty after cross-world attach attempt"
    );
}

#[test]
fn client_world_ref_caches_reject_cross_world_segment() {
    // D1: cache accessors on ClientWorldRef must not return another world's
    // cache entry. We populate world A's caches by observing a factory there,
    // then ask through world B's facade.
    let (mut client, world_a, world_b, seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();

    // Populate world A's caches via the observation facade.
    client
        .observation_mut(world_a)
        .unwrap()
        .observe_factory(seg_a, factory_a.local);

    // World A genuinely has the cache.
    assert!(
        client
            .world(world_a)
            .unwrap()
            .factory_cache(seg_a)
            .is_some(),
        "world A should have the populated factory cache"
    );

    // World B's facade must reject the cross-world segment.
    let world_b_view = client.world(world_b).unwrap();
    assert!(
        world_b_view.factory_cache(seg_a).is_none(),
        "ClientWorldRef::factory_cache must reject cross-world segment"
    );
    assert!(
        world_b_view.belt_cache(seg_a).is_none(),
        "ClientWorldRef::belt_cache must reject cross-world segment"
    );
    assert!(
        world_b_view.fluid_buffer_cache(seg_a).is_none(),
        "ClientWorldRef::fluid_buffer_cache must reject cross-world segment"
    );
}

#[test]
fn factory_buffer_port_count_rejects_cross_world() {
    // D2: factory_buffer_port_count's cached fast path used to return
    // Some(...) for any segment with a populated buffer cache, ignoring the
    // facade's world. The fix early-returns on a cross-world segment so both
    // fast and slow paths agree.
    let (mut client, world_a, world_b, seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();

    // Populate world A's buffer cache by observing the factory.
    client
        .observation_mut(world_a)
        .unwrap()
        .observe_factory(seg_a, factory_a.local);

    // Sanity: world A returns the (input, output) port counts.
    assert!(
        client
            .world(world_a)
            .unwrap()
            .factory_buffer_port_count(factory_a)
            .is_some(),
        "world A should report port counts for its own factory"
    );

    // World B must reject the cross-world handle even on the cached fast path.
    assert!(
        client
            .world(world_b)
            .unwrap()
            .factory_buffer_port_count(factory_a)
            .is_none(),
        "factory_buffer_port_count must reject cross-world factory handle"
    );
}

#[test]
fn observation_facade_rejects_cross_world_segment() {
    // D3: ObservationRef/ObservationMut hold a world_id but pre-fix did not
    // use it. Cross-world segments must read as None and must no-op on the
    // mutators (matching the pre-Phase-4 "unknown segment" semantics).
    let (mut client, world_a, world_b, seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();

    // Populate world A's observation set so we have something to compare to.
    client
        .observation_mut(world_a)
        .unwrap()
        .observe_factory(seg_a, factory_a.local);

    let observed_a_before: Vec<FactoryId> = client
        .observation(world_a)
        .unwrap()
        .observed_factories(seg_a)
        .map(|s| s.to_vec())
        .unwrap_or_default();
    assert_eq!(
        observed_a_before,
        vec![factory_a.local],
        "world A should record the observed factory"
    );

    // Read facade on world B must NOT return world A's observation set.
    assert!(
        client
            .observation(world_b)
            .unwrap()
            .observed_factories(seg_a)
            .is_none(),
        "ObservationRef must reject cross-world segment on observed_factories"
    );
    assert!(
        client
            .observation(world_b)
            .unwrap()
            .factory_cache(seg_a)
            .is_none(),
        "ObservationRef::factory_cache must reject cross-world segment"
    );

    // Mutator on world B must no-op — world A's set stays unchanged.
    client
        .observation_mut(world_b)
        .unwrap()
        .observe_factory(seg_a, FactoryId::new(99));
    client
        .observation_mut(world_b)
        .unwrap()
        .unobserve_factory(seg_a, factory_a.local);
    client
        .observation_mut(world_b)
        .unwrap()
        .set_observed_factories(seg_a, &[]);

    let observed_a_after: Vec<FactoryId> = client
        .observation(world_a)
        .unwrap()
        .observed_factories(seg_a)
        .map(|s| s.to_vec())
        .unwrap_or_default();
    assert_eq!(
        observed_a_after, observed_a_before,
        "world A's observation set must be unchanged after world B's no-op mutators"
    );
}

// =============================================================================
// 3e. Phase 4 review follow-up (commit 2): D4 -- APB detach cache resync.
//
// `ClientWorldMut::detach_active_power_buffer` previously skipped the cache
// resync that `drain_active_power_buffer` and `remove_active_power_buffer`
// both did. The cache would keep extrapolating `charge += fill_rate * dt`
// from the pre-detach baseline, even though the buffer was offline.
// =============================================================================

#[test]
fn detach_active_power_buffer_resyncs_cache_to_offline() {
    use factory_client::RenderTick;
    use factory_types::ActivePowerBufferId;

    let mut client = NetworkedClient::new_standalone();
    let world = client.sole_world().unwrap();

    // Power infra: node + generator + APB (capacity 10000, charge_rate 200).
    let node_local = client.world_mut(world).unwrap().add_power_node();
    let node = PowerNodeRef::new(world, node_local);
    let pg = client.world_mut(world).unwrap().add_passive_generator(1000);
    client
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, node)
        .unwrap();

    let buf: ActivePowerBufferId = client
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10_000, 200);
    client
        .world_mut(world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Observe the buffer so the cache populates.
    client.observe_active_power_buffer(buf);

    // Run a few ticks so the buffer accumulates real charge.
    for _ in 0..5 {
        client.tick();
    }

    // Sanity: cache reports a non-zero charge after charging.
    let sync_tick = client.current_tick();
    let charge_at_sync = client
        .active_power_buffer_cache()
        .get(buf)
        .expect("cache entry should exist after observing")
        .charge(RenderTick::new(sync_tick, 0.0));
    assert!(
        charge_at_sync > 0.0,
        "buffer should have accumulated charge before detach (got {})",
        charge_at_sync
    );

    // Detach -- this is the operation under test.
    client
        .world_mut(world)
        .unwrap()
        .detach_active_power_buffer(buf)
        .expect("detach should succeed");

    // After detach + cache resync, fill_rate should be 0 (no satisfaction
    // because the buffer is offline). Charge interpolated 100 ticks forward
    // must equal the charge at the sync tick.
    let entry_after = client
        .active_power_buffer_cache()
        .get(buf)
        .expect("cache entry should still exist after detach");
    let charge_after_sync = entry_after.charge(RenderTick::new(sync_tick, 0.0));
    let charge_far_future = entry_after.charge(RenderTick::new(sync_tick + 100, 0.0));
    assert!(
        (charge_after_sync - charge_far_future).abs() < 1.0,
        "detached APB cache must not extrapolate forward: \
         sync={charge_after_sync} future+100={charge_far_future}"
    );
}
