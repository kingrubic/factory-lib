//! Verification tests for the per-world facade on `NetworkedClient`.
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
//!    `crates/factory-client/src/world.rs`.
//!
//! 3. **Standalone offline-path roundtrip** — `NetworkedClient::new_standalone()`
//!    + `world_mut(sole).add_segment(seg)` + `world_mut(sole).commit_segment_batch(seg, batch)`
//!    + `tick()` + `world(sole).factory_status(f)` succeeds end-to-end through
//!      the facade with no flat-method fallback.
//!
//! See `docs/claude/client-facades.md` for the facade hierarchy.

use factory_client::factory_core::power::PowerNodeError;
use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_client::factory_core::world::mutation::SegmentMutationBatch;
use factory_client::{NetworkedClient, ObservationMut, ObservationSet};
use factory_spatial_types::WorldCoords;
use factory_types::{
    FactoryId, FactoryRef, FluidNetworkId, FluidNetworkRef, FluidNodeId, FluidNodeRef,
    PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef, PoweredEntityId, RouterId,
    RouterRef, SegmentId, StationId, StationRef, StorageId, StorageRef, WorldId,
};

/// Builds a standalone client with two worlds, each holding one empty
/// segment. Returns `(client, world_a, world_b, seg_a, seg_b)`.
///
/// `world_a` is the default world from `Universe::new`; `world_b` is added
/// directly through the universe accessor since world-allocation is a
/// universe-wide concern with no per-world facade method.
fn two_world_client() -> (NetworkedClient, WorldId, WorldId, SegmentId, SegmentId) {
    let mut client = NetworkedClient::new_standalone();
    let world_a = WorldId(0);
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
    // Phase 7a-i (closed-core boundary): `WorldRef::station_info` /
    // `station_coords` were deleted (`coordinates`/`network_id`
    // relocated to `factory_spatial`). `station_energy_level` is the
    // surviving per-world station accessor — it still carries the
    // cross-world `contains_segment` guard, so a `StationRef` into
    // world A's segment resolves to `None` through world B's facade,
    // exactly like the sibling factory/router/storage tests above.
    assert_eq!(
        client.world(world_b).unwrap().station_energy_level(st_a),
        None
    );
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
    let result = {
        let batch = SegmentMutationBatch::new();

        client
            .world_mut(world_b)
            .unwrap()
            .commit_segment_batch(seg_a, batch)
    };
    assert!(
        result.is_none(),
        "cross-world commit_segment_batch must return None"
    );
}

// =============================================================================
// 3b. Observation decoupling.
// =============================================================================

#[test]
fn observation_methods_live_only_on_observation_mut() {
    // Design lock (see crates/factory-client/src/world.rs and
    // docs/claude/client-facades.md): observation lives ONLY on
    // ObservationRef/Mut, never on ClientWorldRef/Mut. The renderer-
    // side observation signal and the game-state mutation signal must
    // not share a facade — fusing them confuses the API shape and lets
    // observation accidentally leak through mutation flows.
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
    let world = WorldId(0);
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
    let world = WorldId(0);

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

    // commit_segment_batch with an empty batch exercises the facade's commit path.
    let result = {
        let batch = SegmentMutationBatch::new();

        client
            .world_mut(world)
            .unwrap()
            .commit_segment_batch(seg_id, batch)
    };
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
// 3d. Cross-world validation regression tests.
//
// Cover the validation gaps for cross-world handle leaks:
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
    let world_a = WorldId(0);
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
    // world B must be rejected before the underlying power graph is
    // corrupted. The check lives on the core `WorldMut` facade — power
    // mutations no longer hang off `ClientWorldMut`.
    let (mut client, _world_a, world_b, _seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();

    let node_b_local = client
        .host_mut()
        .universe_mut()
        .world_mut(world_b)
        .unwrap()
        .add_power_node();
    let node_b = PowerNodeRef::new(world_b, node_b_local);

    let result = client
        .host_mut()
        .universe_mut()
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
    // D3: ObservationRef/ObservationMut hold a world_id and use it to
    // gate every segment-keyed accessor. Cross-world segments must
    // read as None and must no-op on the mutators (matching the
    // "unknown segment" semantics).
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
// 3e. APB detach cache resync regression.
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
    let world = WorldId(0);

    // Power infra: node + generator + APB (capacity 10000, charge_rate 200).
    let buf = {
        let mut w = client.host_mut().universe_mut().world_mut(world).unwrap();
        let node_local = w.add_power_node();
        let node = PowerNodeRef::new(world, node_local);
        let pg = w.add_passive_generator(1000);
        w.attach_passive_generator(pg, node).unwrap();
        let buf: ActivePowerBufferId = w.add_active_power_buffer(10_000, 200);
        w.attach_active_power_buffer(buf, node).unwrap();
        buf
    };

    // Observe the buffer so the cache populates.
    client
        .observation_mut(world)
        .unwrap()
        .observe_active_power_buffer(buf);

    // Run a few ticks so the buffer accumulates real charge.
    for _ in 0..5 {
        client.tick();
    }

    // Sanity: cache reports a non-zero charge after charging.
    let sync_tick = client.current_tick();
    let charge_at_sync = client
        .observation(world)
        .unwrap()
        .active_power_buffer_cache()
        .expect("APB cache should exist after observing")
        .get(buf)
        .expect("cache entry should exist after observing")
        .charge(RenderTick::new(sync_tick, 0.0));
    assert!(
        charge_at_sync > 0.0,
        "buffer should have accumulated charge before detach (got {})",
        charge_at_sync
    );

    // Detach -- this is the operation under test. Bypasses the client
    // facade (direct power ops live on the core `WorldMut`, not on
    // `ClientWorldMut`); the explicit APB cache resync mirrors what
    // the client-side detach helper does.
    client
        .host_mut()
        .universe_mut()
        .world_mut(world)
        .unwrap()
        .detach_active_power_buffer(buf)
        .expect("detach should succeed");
    client.sync_apb_cache_after_mutation(world, buf);

    // After detach + cache resync, fill_rate should be 0 (no satisfaction
    // because the buffer is offline). Charge interpolated 100 ticks forward
    // must equal the charge at the sync tick.
    let observation = client.observation(world).unwrap();
    let cache_after = observation
        .active_power_buffer_cache()
        .expect("APB cache should exist after detach");
    let entry_after = cache_after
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

// =============================================================================
// 4. Declarative ObservationSet + APB-per-world.
//
// `ObservationSet` + `set_observation` / `extend_observation` /
// `clear_observation` live on `ObservationMut`; the APB cache is keyed
// `HashMap<WorldId, EntityCache<...>>`, and APB observation lives on
// `ObservationMut` (no flat `NetworkedClient` APB methods).
// =============================================================================

/// Builds a single-world client with two segments, each containing two
/// factories — i.e. four factories total, reachable as `FactoryRef::new(seg_X,
/// FactoryId::new(i))` for `i in 0..2`. Used for the declarative-set tests
/// that need to exercise the per-segment grouping path.
fn single_world_two_segments_two_factories() -> (NetworkedClient, WorldId, SegmentId, SegmentId) {
    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);

    let seg0_segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world);
    let seg0 = client
        .world_mut(world)
        .unwrap()
        .add_segment(seg0_segment)
        .unwrap();

    let seg1_segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world);
    let seg1 = client
        .world_mut(world)
        .unwrap()
        .add_segment(seg1_segment)
        .unwrap();

    (client, world, seg0, seg1)
}

#[test]
fn set_observation_replaces_prior_set() {
    // Observe [A, B] imperatively, then set_observation({[B, C]}):
    //   A must be unobserved, C newly observed.
    let (mut client, world, seg, seg1) = single_world_two_segments_two_factories();
    let f_a = FactoryRef::new(seg, FactoryId::new(0));
    let f_b = FactoryRef::new(seg, FactoryId::new(1));
    // Third factory in seg1 to act as "C" — single_world_two_segments_two_factories
    // gives us two factories per segment already.
    let f_c = FactoryRef::new(seg1, FactoryId::new(0));

    // Imperative set-up: observe A + B in seg, and also observe C in seg1
    // to populate seg1's factory cache. Then imperatively remove C so the
    // "prior frame state" is just [A, B] across both segments.
    {
        let mut obs = client.observation_mut(world).unwrap();
        obs.observe_factory(seg, f_a.local);
        obs.observe_factory(seg, f_b.local);
        obs.observe_factory(seg1, f_c.local);
        obs.unobserve_factory(seg1, f_c.local);
    }

    // Now set_observation({B, C}) — replaces prior set.
    let new_set = ObservationSet::with_factories(vec![f_b, f_c]);
    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&new_set);

    let obs = client.observation(world).unwrap();
    let seg_observed = obs.observed_factories(seg).unwrap_or(&[]);
    let seg1_observed = obs.observed_factories(seg1).unwrap_or(&[]);
    assert!(
        !seg_observed.contains(&f_a.local),
        "A must be unobserved after set_observation replace; got {seg_observed:?}"
    );
    assert!(
        seg_observed.contains(&f_b.local),
        "B must remain observed; got {seg_observed:?}"
    );
    assert!(
        seg1_observed.contains(&f_c.local),
        "C must be newly observed in seg1; got {seg1_observed:?}"
    );
}

#[test]
fn set_observation_groups_by_segment() {
    let (mut client, world, seg0, seg1) = single_world_two_segments_two_factories();
    let set = ObservationSet::with_factories(vec![
        FactoryRef::new(seg0, FactoryId::new(0)),
        FactoryRef::new(seg0, FactoryId::new(1)),
        FactoryRef::new(seg1, FactoryId::new(0)),
    ]);
    client.observation_mut(world).unwrap().set_observation(&set);

    let obs = client.observation(world).unwrap();
    let seg0_observed: Vec<FactoryId> = obs.observed_factories(seg0).unwrap_or(&[]).to_vec();
    let seg1_observed: Vec<FactoryId> = obs.observed_factories(seg1).unwrap_or(&[]).to_vec();
    assert_eq!(
        seg0_observed,
        vec![FactoryId::new(0), FactoryId::new(1)],
        "seg0 should hold both factory ids (sorted)"
    );
    assert_eq!(
        seg1_observed,
        vec![FactoryId::new(0)],
        "seg1 should hold exactly the single factory id from the set"
    );
}

#[test]
fn set_observation_skips_cross_world_refs() {
    let (mut client, world_a, world_b, seg_a, _seg_b, factory_a) =
        two_world_client_with_factory_in_a();
    // Add a factory to world B so we have something to legitimately observe.
    let seg_b2_segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world_b);
    let seg_b2 = client
        .world_mut(world_b)
        .unwrap()
        .add_segment(seg_b2_segment)
        .unwrap();
    let factory_b = FactoryRef::new(seg_b2, FactoryId::new(0));

    // Mix cross-world factory_a (in world A's seg_a) with factory_b (in world B).
    let set = ObservationSet::with_factories(vec![factory_a, factory_b]);
    client
        .observation_mut(world_b)
        .unwrap()
        .set_observation(&set);

    // World B sees factory_b only; seg_a has no cache in world B (cross-world
    // skip).
    let obs_b = client.observation(world_b).unwrap();
    let seg_b2_observed = obs_b.observed_factories(seg_b2).unwrap_or(&[]);
    assert_eq!(
        seg_b2_observed,
        &[factory_b.local],
        "world B should have observed factory_b"
    );
    assert!(
        obs_b.observed_factories(seg_a).is_none(),
        "world B facade must not create a cache for world A's segment"
    );

    // World A's observation state is untouched by a set_observation on world B.
    assert!(
        client
            .observation(world_a)
            .unwrap()
            .observed_factories(seg_a)
            .map(|s| s.is_empty())
            .unwrap_or(true),
        "world A's factory must NOT have been observed via world B's facade"
    );
}

/// Router equivalent of [`set_observation_skips_cross_world_refs`]: a
/// `RouterRef` whose segment lives in world A, applied via world B's
/// `observation_mut`, must be silently filtered. No router cache should be
/// created for seg_a as a side effect of world B's apply.
///
/// (The `ObservationRef` facade doesn't expose `observed_routers` today, so
/// the universe-scoped `render_view().router_cache(seg)` is the right
/// observation here — the cross-world filter is verified by checking that
/// no cache slot was materialized at all.)
#[test]
fn set_observation_skips_cross_world_router_refs() {
    use factory_client::factory_core::world::mutation::{RouterSpec, SegmentMutationBatch};
    let (mut client, world_a, world_b, seg_a, _seg_b) = two_world_client();

    let mut batch = SegmentMutationBatch::new();
    batch.add_router(RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 1,
        rr_output_count: 0,
    });
    client
        .world_mut(world_a)
        .unwrap()
        .commit_segment_batch(seg_a, batch)
        .unwrap()
        .unwrap();

    let router_a = RouterRef::new(seg_a, RouterId::new(0));

    client
        .observation_mut(world_b)
        .unwrap()
        .set_observation(&ObservationSet::with_routers(vec![router_a]));

    assert!(
        client.render_view().router_cache(seg_a).is_none(),
        "cross-world apply on world B must not materialize a router cache for world A's segment"
    );
    assert_eq!(
        client.render_view().observed_routers(seg_a).unwrap_or(&[]),
        &[] as &[RouterId],
        "world A's router observation must remain empty after world B's cross-world apply"
    );
}

/// Storage equivalent of [`set_observation_skips_cross_world_refs`].
#[test]
fn set_observation_skips_cross_world_storage_refs() {
    use factory_client::SlotLimitConfig;
    use factory_client::factory_core::world::mutation::{SegmentMutationBatch, StorageSpec};
    let (mut client, world_a, world_b, seg_a, _seg_b) = two_world_client();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let mut batch = SegmentMutationBatch::new();
    batch.add_storage(StorageSpec::new(8, cfg));
    client
        .world_mut(world_a)
        .unwrap()
        .commit_segment_batch(seg_a, batch)
        .unwrap()
        .unwrap();

    let storage_a = StorageRef::new(seg_a, StorageId::new(0));

    client
        .observation_mut(world_b)
        .unwrap()
        .set_observation(&ObservationSet::with_storages(vec![storage_a]));

    assert!(
        client.render_view().storage_cache(seg_a).is_none(),
        "cross-world apply on world B must not materialize a storage cache for world A's segment"
    );
    assert_eq!(
        client.render_view().observed_storages(seg_a).unwrap_or(&[]),
        &[] as &[StorageId],
        "world A's storage observation must remain empty after world B's cross-world apply"
    );
}

#[test]
fn extend_observation_adds_without_removing() {
    let (mut client, world, seg, seg1) = single_world_two_segments_two_factories();
    let f_a = FactoryRef::new(seg, FactoryId::new(0));
    let f_b = FactoryRef::new(seg, FactoryId::new(1));
    let f_c = FactoryRef::new(seg1, FactoryId::new(0));

    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_factories(vec![f_a, f_b]));

    client
        .observation_mut(world)
        .unwrap()
        .extend_observation(&ObservationSet::with_factories(vec![f_b, f_c]));

    let obs = client.observation(world).unwrap();
    let seg_observed = obs.observed_factories(seg).unwrap();
    let seg1_observed = obs.observed_factories(seg1).unwrap();
    assert!(
        seg_observed.contains(&f_a.local),
        "A must remain observed after extend"
    );
    assert!(
        seg_observed.contains(&f_b.local),
        "B must remain observed after extend"
    );
    assert!(
        seg1_observed.contains(&f_c.local),
        "C must be added by extend"
    );
}

#[test]
fn clear_observation_empties_all_segments() {
    let (mut client, world, seg0, seg1) = single_world_two_segments_two_factories();
    let f_a = FactoryRef::new(seg0, FactoryId::new(0));
    let f_c = FactoryRef::new(seg1, FactoryId::new(0));

    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_factories(vec![f_a, f_c]));

    client.observation_mut(world).unwrap().clear_observation();

    let obs = client.observation(world).unwrap();
    assert_eq!(
        obs.observed_factories(seg0).unwrap_or(&[]),
        &[] as &[FactoryId]
    );
    assert_eq!(
        obs.observed_factories(seg1).unwrap_or(&[]),
        &[] as &[FactoryId]
    );
}

#[test]
fn set_observation_empty_is_clear() {
    let (mut client, world, seg0, seg1) = single_world_two_segments_two_factories();
    let f_a = FactoryRef::new(seg0, FactoryId::new(0));
    let f_c = FactoryRef::new(seg1, FactoryId::new(0));

    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_factories(vec![f_a, f_c]));

    // Empty set must behave identically to clear_observation.
    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::new());

    let obs = client.observation(world).unwrap();
    assert_eq!(
        obs.observed_factories(seg0).unwrap_or(&[]),
        &[] as &[FactoryId]
    );
    assert_eq!(
        obs.observed_factories(seg1).unwrap_or(&[]),
        &[] as &[FactoryId]
    );
}

// -----------------------------------------------------------------------------
// APB observation — per-world cache + ObservationMut surface.
// -----------------------------------------------------------------------------

/// Builds a two-world client. World A gets TWO APBs (capacities 10_000 and
/// 30_000), world B gets ONE APB (capacity 20_000). Because APB id space is
/// per-world, this asymmetry lets tests observe an id through the "wrong"
/// world's facade and prove the cache is genuinely scoped: IDs valid in
/// world A's second APB slot are not valid in world B. Returns
/// `(client, world_a, world_b, apb_a0, apb_a1, apb_b)`.
fn two_world_client_with_apb_each() -> (
    NetworkedClient,
    WorldId,
    WorldId,
    factory_types::ActivePowerBufferId,
    factory_types::ActivePowerBufferId,
    factory_types::ActivePowerBufferId,
) {
    use factory_types::ActivePowerBufferId;
    let mut client = NetworkedClient::new_standalone();
    let world_a = WorldId(0);
    let world_b = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    // World A infra: two APBs so world A's id space extends past world B's.
    let (apb_a0, apb_a1) = {
        let mut w = client.host_mut().universe_mut().world_mut(world_a).unwrap();
        let node_a_local = w.add_power_node();
        let node_a = PowerNodeRef::new(world_a, node_a_local);
        let pg_a = w.add_passive_generator(5000);
        w.attach_passive_generator(pg_a, node_a).unwrap();
        let apb_a0: ActivePowerBufferId = w.add_active_power_buffer(10_000, 200);
        w.attach_active_power_buffer(apb_a0, node_a).unwrap();
        let apb_a1: ActivePowerBufferId = w.add_active_power_buffer(30_000, 500);
        w.attach_active_power_buffer(apb_a1, node_a).unwrap();
        (apb_a0, apb_a1)
    };

    // World B infra: single APB at capacity 20_000 (distinct from world A's).
    let apb_b = {
        let mut w = client.host_mut().universe_mut().world_mut(world_b).unwrap();
        let node_b_local = w.add_power_node();
        let node_b = PowerNodeRef::new(world_b, node_b_local);
        let pg_b = w.add_passive_generator(1000);
        w.attach_passive_generator(pg_b, node_b).unwrap();
        let apb_b: ActivePowerBufferId = w.add_active_power_buffer(20_000, 400);
        w.attach_active_power_buffer(apb_b, node_b).unwrap();
        apb_b
    };

    (client, world_a, world_b, apb_a0, apb_a1, apb_b)
}

#[test]
fn apb_observation_cross_world_leak_closed() {
    // Pre-Phase-5: the APB cache was a single universe-wide map, and
    // `sync_active_power_buffers` scanned every world looking for each
    // observed id — so observing an id through world B's facade would
    // pick up whichever world claimed it first. With per-world partitioning,
    // observing an id unknown to world B yields no cache entry at all.
    //
    // World A has TWO APBs (apb_a0, apb_a1). World B has ONE (apb_b). Because
    // APB id space is per-world, world A's apb_a1 has a numeric id outside
    // world B's valid range. Observing apb_a1 through world B's facade must
    // NOT produce a synced entry.
    let (mut client, world_a, world_b, _apb_a0, apb_a1, _apb_b) = two_world_client_with_apb_each();

    client
        .observation_mut(world_b)
        .unwrap()
        .observe_active_power_buffer(apb_a1);

    let obs_b = client.observation(world_b).unwrap();
    let cache_b = obs_b
        .active_power_buffer_cache()
        .expect("world B cache should exist: observe_active_power_buffer creates the partition");
    assert!(
        cache_b.get(apb_a1).is_none(),
        "world B must not hold a cache entry for an APB id unknown to world B"
    );
    // World A's partition does not exist (nobody observed in world A).
    assert!(
        client
            .observation(world_a)
            .unwrap()
            .active_power_buffer_cache()
            .is_none(),
        "world A should have no APB cache until someone observes there"
    );
}

#[test]
fn apb_cache_per_world_isolation() {
    // Observe each world's APB through its own facade; prove each world's
    // cache entry reflects THAT world's capacity. APB ids can numerically
    // overlap between worlds (per-world allocation), so the signal of
    // isolation is the capacity value, not entry presence at a numeric id.
    let (mut client, world_a, world_b, apb_a0, _apb_a1, apb_b) = two_world_client_with_apb_each();

    client
        .observation_mut(world_a)
        .unwrap()
        .observe_active_power_buffer(apb_a0);
    client
        .observation_mut(world_b)
        .unwrap()
        .observe_active_power_buffer(apb_b);

    let capacity_a = client
        .observation(world_a)
        .unwrap()
        .active_power_buffer_cache()
        .and_then(|c| c.get(apb_a0))
        .expect("world A should have apb_a0 in its cache")
        .capacity();
    assert_eq!(
        capacity_a, 10_000,
        "world A's cache entry must reflect world A's apb_a0 capacity, not world B's"
    );

    let obs_b = client.observation(world_b).unwrap();
    let entry_b = obs_b
        .active_power_buffer_cache()
        .and_then(|c| c.get(apb_b))
        .expect("world B should have apb_b in its cache");
    assert_eq!(
        entry_b.capacity(),
        20_000,
        "world B's cache entry must reflect world B's apb_b capacity, not world A's"
    );
}

#[test]
fn apb_observation_via_set_observation() {
    use factory_client::RenderTick;
    let (mut client, world_a, _world_b, apb_a0, _apb_a1, _apb_b) = two_world_client_with_apb_each();

    // Tick once so the APB accumulates some charge before observation.
    // set_observation syncs immediately on registration, so the cache
    // reflects current state.
    client.tick();

    let set = ObservationSet::with_active_power_buffers(vec![apb_a0]);
    client
        .observation_mut(world_a)
        .unwrap()
        .set_observation(&set);

    let tick = client.current_tick();
    let obs = client.observation(world_a).unwrap();
    let cache = obs
        .active_power_buffer_cache()
        .expect("world A should have APB cache after set_observation");
    let entry = cache.get(apb_a0).expect("apb_a0 entry should exist");
    assert_eq!(entry.capacity(), 10_000);
    // Can read charge at current tick (interpolation harness works).
    let _charge = entry.charge(RenderTick::at_tick(tick));
}

#[test]
fn observed_active_power_buffers_lists_current_set() {
    let (mut client, world_a, _world_b, apb_a0, _apb_a1, _apb_b) = two_world_client_with_apb_each();

    // Before any observation: None.
    assert!(
        client
            .observation(world_a)
            .unwrap()
            .observed_active_power_buffers()
            .is_none(),
        "observed_active_power_buffers is None before any observation"
    );

    client
        .observation_mut(world_a)
        .unwrap()
        .observe_active_power_buffer(apb_a0);

    let observed = client
        .observation(world_a)
        .unwrap()
        .observed_active_power_buffers()
        .map(|s| s.to_vec())
        .unwrap_or_default();
    assert_eq!(observed, vec![apb_a0]);
}

// =============================================================================
// Belt observation.
// =============================================================================

/// Builds a client with one world containing one segment with a source
/// factory, a storage, and a belt connecting them. Returns the belt id.
fn single_segment_with_belt() -> (NetworkedClient, WorldId, SegmentId, factory_types::BeltId) {
    use factory_client::SlotLimitConfig;
    use factory_client::factory_core::utils::builders::EdgeSpec;
    use factory_types::{BeltDistance, BeltId, BeltSpeed, ITEM_SIZE};

    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3))
        .storage(100, cfg)
        .edge(
            EdgeSpec::factory_to_storage(0, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .build_for_world(client.universe(), world);
    let seg_id = client.world_mut(world).unwrap().add_segment(seg).unwrap();

    (client, world, seg_id, BeltId::new(0))
}

#[test]
fn belt_observation_cross_world_rejected() {
    use factory_types::{BeltId, BeltRef};
    let (mut client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let b_a = BeltRef::new(seg_a, BeltId::new(0));

    // Observe through world_b's facade — cross-world ref must be ignored.
    client
        .observation_mut(world_b)
        .unwrap()
        .observe_belt(seg_a, b_a.local);
    assert!(
        client
            .observation(world_b)
            .unwrap()
            .observed_belts(seg_a)
            .is_none(),
        "world_b should not have belt observation for a seg_a belt"
    );

    // set_observation with a cross-world belt must also skip it silently.
    let set = ObservationSet::with_belts(vec![b_a]);
    client
        .observation_mut(world_b)
        .unwrap()
        .set_observation(&set);
    assert!(
        client
            .observation(world_b)
            .unwrap()
            .observed_belts(seg_a)
            .is_none()
    );
}

#[test]
fn belt_observation_set_replaces_prior() {
    use factory_client::SlotLimitConfig;
    use factory_client::factory_core::utils::builders::EdgeSpec;
    use factory_types::{BeltDistance, BeltId, BeltRef, BeltSpeed, ITEM_SIZE};

    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build a segment with two factories, two storages, two belts.
    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3))
        .factory(FactoryBuilder::source(2, 1, 3))
        .storage(100, cfg)
        .storage(100, cfg)
        .edge(
            EdgeSpec::factory_to_storage(0, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .edge(
            EdgeSpec::factory_to_storage(1, 1)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .build_for_world(client.universe(), world);
    let seg_id = client.world_mut(world).unwrap().add_segment(seg).unwrap();

    let b0 = BeltRef::new(seg_id, BeltId::new(0));
    let b1 = BeltRef::new(seg_id, BeltId::new(1));

    // Observe b0 first.
    client
        .observation_mut(world)
        .unwrap()
        .observe_belt(seg_id, b0.local);
    assert_eq!(
        client
            .observation(world)
            .unwrap()
            .observed_belts(seg_id)
            .unwrap(),
        &[b0.local]
    );

    // set_observation({ belts: [b1] }) — drops b0, adds b1.
    let set = ObservationSet::with_belts(vec![b1]);
    client.observation_mut(world).unwrap().set_observation(&set);
    assert_eq!(
        client
            .observation(world)
            .unwrap()
            .observed_belts(seg_id)
            .unwrap(),
        &[b1.local]
    );
}

#[test]
fn belt_observation_gates_sync() {
    // Only observed belts populate LocalBeltCache; unobserved belts do not.
    let (mut client, world, seg, belt_id) = single_segment_with_belt();

    // No observation yet — tick and confirm no belt cache materialized.
    let _ = client.tick();
    assert!(
        client.world(world).unwrap().belt_cache(seg).is_none(),
        "belt cache must not exist without observation"
    );

    // Observe the belt, tick, cache appears.
    client
        .observation_mut(world)
        .unwrap()
        .observe_belt(seg, belt_id);
    // Run a bunch of ticks so the belt executes at least once (source
    // factory produces items every 3 ticks; belt wakes on back_added).
    for _ in 0..20 {
        client.tick();
    }
    assert!(
        client
            .world(world)
            .unwrap()
            .belt_cache(seg)
            .unwrap()
            .get(belt_id)
            .is_some(),
        "observed belt must have a cache entry after executing"
    );
}

#[test]
fn observe_segment_belts_covers_all_alive() {
    // observe_segment_belts enumerates alive belts (via Segment::alive_belts),
    // which is correct across tombstones — belts in segments with removed
    // slots still observe every live id.
    let (mut client, world, seg, belt_id) = single_segment_with_belt();

    client
        .observation_mut(world)
        .unwrap()
        .observe_segment_belts(seg);
    let obs = client.observation(world).unwrap();
    let observed = obs.observed_belts(seg).map(|s| s.to_vec());
    assert_eq!(observed, Some(vec![belt_id]));
}

#[test]
fn unobserve_belt_drops_cache_entry() {
    let (mut client, world, seg, belt_id) = single_segment_with_belt();

    client
        .observation_mut(world)
        .unwrap()
        .observe_belt(seg, belt_id);
    for _ in 0..20 {
        client.tick();
    }
    assert!(
        client
            .world(world)
            .unwrap()
            .belt_cache(seg)
            .unwrap()
            .get(belt_id)
            .is_some()
    );

    client
        .observation_mut(world)
        .unwrap()
        .unobserve_belt(seg, belt_id);
    // Cache partition may be retained (empty) or dropped entirely; the
    // specific entry must be gone.
    {
        let world_ref = client.world(world).unwrap();
        if let Some(cache) = world_ref.belt_cache(seg) {
            assert!(
                cache.get(belt_id).is_none(),
                "unobserved belt must have its cache entry dropped"
            );
        }
    }
    // Observed list is now empty.
    let obs = client.observation(world).unwrap();
    assert!(obs.observed_belts(seg).is_none());
}

#[test]
fn clear_observation_drops_belts() {
    let (mut client, world, seg, belt_id) = single_segment_with_belt();

    client
        .observation_mut(world)
        .unwrap()
        .observe_belt(seg, belt_id);
    client.observation_mut(world).unwrap().clear_observation();
    assert!(
        client
            .observation(world)
            .unwrap()
            .observed_belts(seg)
            .is_none()
    );
}

// =============================================================================
// Fluid tank observation.
// =============================================================================

/// Helper: build a standalone client with one segment containing one fluid
/// network with two tanks on the same node and a passive source filling them.
/// Returns (client, world, seg, t_a, t_b) where both tanks live on the same
/// network.
fn single_world_shared_network_with_tanks() -> (
    NetworkedClient,
    WorldId,
    SegmentId,
    factory_types::FluidTankRef,
    factory_types::FluidTankRef,
) {
    use factory_client::factory_core::utils::builders::SegmentBuilder;
    use factory_types::FluidTankRef;

    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);

    let seg = SegmentBuilder::new().build_for_world(client.universe(), world);
    let seg_id = client.world_mut(world).unwrap().add_segment(seg).unwrap();

    // Build topology: one node with two tanks, passive source attached so the
    // pool fills every tick.
    let (node, _network) = client
        .world_mut(world)
        .unwrap()
        .add_fluid_node(seg_id)
        .unwrap();
    let t_a = client
        .world_mut(world)
        .unwrap()
        .add_tank(node, 10_000)
        .unwrap();
    let t_b = client
        .world_mut(world)
        .unwrap()
        .add_tank(node, 10_000)
        .unwrap();
    let source = client
        .world_mut(world)
        .unwrap()
        .add_passive_fluid_source(seg_id, 100)
        .unwrap();
    client
        .world_mut(world)
        .unwrap()
        .attach_passive_fluid_source(seg_id, source, node.local)
        .unwrap();

    (
        client,
        world,
        seg_id,
        FluidTankRef::new(seg_id, t_a),
        FluidTankRef::new(seg_id, t_b),
    )
}

#[test]
fn fluid_tank_observation_cross_world_rejected() {
    use factory_types::{FluidTankId, FluidTankRef};
    let (mut client, _world_a, world_b, seg_a, _seg_b) = two_world_client();
    let t_a = FluidTankRef::new(seg_a, FluidTankId::new(0));

    // Observe through world_b's facade — cross-world ref must be silently
    // skipped (no cache materialized).
    client
        .observation_mut(world_b)
        .unwrap()
        .observe_fluid_tank(t_a);
    assert!(
        client
            .observation(world_b)
            .unwrap()
            .observed_fluid_tanks()
            .is_none(),
        "world_b should not have tank observation for a world_a tank"
    );

    // set_observation with a cross-world tank must also skip silently.
    let set = ObservationSet::with_fluid_tanks(vec![t_a]);
    client
        .observation_mut(world_b)
        .unwrap()
        .set_observation(&set);
    // After set_observation, world_b may have a cache partition but with no
    // observed tanks.
    let observed = client
        .observation(world_b)
        .unwrap()
        .observed_fluid_tanks()
        .map(|t| t.to_vec())
        .unwrap_or_default();
    assert!(
        observed.is_empty(),
        "world_b observation must not contain world_a tank"
    );
}

#[test]
fn fluid_tank_observation_populates_cache() {
    let (mut client, world, _seg, t_a, _t_b) = single_world_shared_network_with_tanks();

    // Run a couple of ticks so the network has non-zero pool level.
    for _ in 0..5 {
        client.tick();
    }

    client
        .observation_mut(world)
        .unwrap()
        .observe_fluid_tank(t_a);

    let obs = client.observation(world).unwrap();
    let cache = obs
        .fluid_network_pool_cache()
        .expect("cache exists after observe");
    // One entry for the tank's resolved network.
    assert_eq!(cache.entries().count(), 1);
}

#[test]
fn fluid_tanks_on_same_network_share_cache() {
    let (mut client, world, _seg, t_a, t_b) = single_world_shared_network_with_tanks();

    for _ in 0..5 {
        client.tick();
    }

    let set = ObservationSet::with_fluid_tanks(vec![t_a, t_b]);
    client.observation_mut(world).unwrap().set_observation(&set);

    let obs = client.observation(world).unwrap();
    let cache = obs.fluid_network_pool_cache().unwrap();
    assert_eq!(
        cache.entries().count(),
        1,
        "sibling tanks on the same network share one cache entry"
    );
}

#[test]
fn unobserve_one_sibling_keeps_other_updating() {
    // Regression for the adversarial-review sibling-unobserve bug: removing
    // one of two tanks on the same network must not prune the network cache
    // entry while the other tank is still observed.
    let (mut client, world, _seg, t_a, t_b) = single_world_shared_network_with_tanks();

    for _ in 0..5 {
        client.tick();
    }

    client
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_fluid_tanks(vec![t_a, t_b]));

    // Unobserve t_a; t_b still observes the network.
    client
        .observation_mut(world)
        .unwrap()
        .unobserve_fluid_tank(t_a);

    let obs = client.observation(world).unwrap();
    let cache = obs.fluid_network_pool_cache().unwrap();
    assert_eq!(
        cache.entries().count(),
        1,
        "network cache entry stays live while any observed tank resolves to it"
    );
    assert_eq!(
        cache.observed_tanks(),
        &[t_b],
        "only t_b remains in the observed set"
    );
}

#[test]
fn fluid_network_pool_interpolates_fill() {
    // Passive-fill network: pool rises at passive_production / FLUID_SCALE
    // mB per tick. Interpolation at sync_tick + 0.5 must show the correct
    // mid-tick level. This is the regression guard for the adversarial-review
    // "fill case frozen" blocker — using only pool_net_drain_rate freezes here.
    use factory_client::RenderTick;

    let (mut client, world, _seg, t_a, _t_b) = single_world_shared_network_with_tanks();

    // Tick until the pool has room and the network is in steady fill state.
    for _ in 0..5 {
        client.tick();
    }

    client
        .observation_mut(world)
        .unwrap()
        .observe_fluid_tank(t_a);

    let network = client
        .world(world)
        .unwrap()
        .fluid_tank_network(t_a)
        .expect("tank resolves to network");
    let obs = client.observation(world).unwrap();
    let cache = obs.fluid_network_pool_cache().unwrap();
    let entry = cache.get(network).expect("network has cache entry");
    let sync_tick = entry.sync_tick();
    let level_at_sync = entry.interpolated_level(RenderTick::at_tick(sync_tick));
    let level_half_tick = entry.interpolated_level(RenderTick::new(sync_tick, 0.5));
    // Rate is +100 mB/tick; half-tick ahead expects level_at_sync + 50.
    let delta = level_half_tick - level_at_sync;
    assert!(
        (delta - 50.0).abs() < 1.0,
        "fill interpolation delta expected ≈50, got {delta}"
    );
}

#[test]
fn clear_observation_drops_fluid_tanks() {
    let (mut client, world, _seg, t_a, _t_b) = single_world_shared_network_with_tanks();
    for _ in 0..5 {
        client.tick();
    }
    client
        .observation_mut(world)
        .unwrap()
        .observe_fluid_tank(t_a);
    client.observation_mut(world).unwrap().clear_observation();
    let obs = client.observation(world).unwrap();
    let observed = obs
        .observed_fluid_tanks()
        .map(|t| t.to_vec())
        .unwrap_or_default();
    assert!(observed.is_empty());
}

// =============================================================================
// Adversarial-review regression tests.
// =============================================================================

/// Regression: removing an observed belt must drop it from belt_observations
/// too. Otherwise `BeltId` slot reuse (tombstoned SoA arrays recycle indices)
/// would silently observe the next belt allocated at the same slot.
#[test]
fn removed_belt_is_unobserved_so_slot_reuse_does_not_transfer_observation() {
    use factory_client::SlotLimitConfig;
    use factory_client::factory_core::utils::builders::EdgeSpec;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_types::{BeltDistance, BeltId, BeltSpeed, ITEM_SIZE};

    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3))
        .storage(100, cfg)
        .edge(
            EdgeSpec::factory_to_storage(0, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .build_for_world(client.universe(), world);
    let seg_id = client.world_mut(world).unwrap().add_segment(seg).unwrap();

    let belt_id = BeltId::new(0);
    client
        .observation_mut(world)
        .unwrap()
        .observe_belt(seg_id, belt_id);

    // Remove the belt via mutation. The bitmap-driven removal walk in
    // `apply_dirty_caches` (reading `cache_tracking.belt_removed`)
    // should pull the id out of belt_observations.
    client
        .world_mut(world)
        .unwrap()
        .commit_segment_batch(seg_id, {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_belt(belt_id);
            batch
        })
        .unwrap()
        .unwrap();

    assert!(
        client
            .observation(world)
            .unwrap()
            .observed_belts(seg_id)
            .is_none(),
        "removed belt must be dropped from the observation set"
    );
}

/// Regression: removing an observed tank must drop it from observed_fluid_tanks.
/// FluidTankId is a tombstoned narrow slot index — without this cleanup, a
/// reused slot's new tank would silently appear in the observation set.
#[test]
fn removed_tank_is_unobserved_so_slot_reuse_does_not_transfer_observation() {
    let (mut client, world, seg_id, t_a, _t_b) = single_world_shared_network_with_tanks();
    for _ in 0..3 {
        client.tick();
    }

    client
        .observation_mut(world)
        .unwrap()
        .observe_fluid_tank(t_a);
    assert!(
        client
            .observation(world)
            .unwrap()
            .observed_fluid_tanks()
            .unwrap()
            .contains(&t_a)
    );

    // Remove t_a. `remove_tank` routes through commit_segment_batch →
    // bitmap-driven `apply_dirty_caches` (reads
    // `cache_tracking.tank_removed`).
    client
        .world_mut(world)
        .unwrap()
        .remove_tank(seg_id, t_a.local)
        .unwrap();

    let observed = client
        .observation(world)
        .unwrap()
        .observed_fluid_tanks()
        .map(|t| t.to_vec())
        .unwrap_or_default();
    assert!(
        !observed.contains(&t_a),
        "removed tank ref must be dropped from the observation set; got {observed:?}"
    );
}

/// Regression: `sync_fluid_network_pools` must not preserve stale cache
/// entries when `fluid_network_stats` / `fluid_pool_rate_per_tick` return
/// `None` for a still-resolvable tank network. Originally the network was
/// inserted into the `retained` set before the stats fetch, so a transient
/// stats failure would keep a stale entry through `prune_missing`.
///
/// Hard to engineer a transient stats failure in a unit test (the stats/rate
/// calls can't realistically return None mid-sync without a structural race),
/// so this test exercises the expected behavior via the steady-state path
/// and leaves the race-window verification to code review.
#[test]
fn tank_network_stats_available_during_sync_keeps_entry_current() {
    let (mut client, world, _seg_id, t_a, _t_b) = single_world_shared_network_with_tanks();
    for _ in 0..5 {
        client.tick();
    }
    client
        .observation_mut(world)
        .unwrap()
        .observe_fluid_tank(t_a);

    // Cache entry exists and matches the current network.
    let network = client
        .world(world)
        .unwrap()
        .fluid_tank_network(t_a)
        .expect("tank resolves to network");
    let obs = client.observation(world).unwrap();
    let cache = obs.fluid_network_pool_cache().unwrap();
    assert!(cache.get(network).is_some(), "entry exists post-observe");
}

/// Regression: extend_observation with many fluid tanks must not be O(N·M).
/// Pre-fix, `observe_fluid_tank` eagerly called `sync_fluid_network_pools`
/// for every added tank; with M already-observed tanks the loop was
/// quadratic. The fix registers observations inside `extend_observation`
/// without mid-loop syncing and does ONE sync at the end. This test is a
/// behavior check (not a perf check): adding many tanks leaves exactly one
/// shared cache entry for the shared network.
#[test]
fn extend_observation_batches_tank_sync() {
    let (mut client, world, _seg_id, t_a, t_b) = single_world_shared_network_with_tanks();
    for _ in 0..3 {
        client.tick();
    }

    // Add both tanks via extend_observation — they share one network.
    let extension = ObservationSet::with_fluid_tanks(vec![t_a, t_b]);
    client
        .observation_mut(world)
        .unwrap()
        .extend_observation(&extension);

    let obs = client.observation(world).unwrap();
    let cache = obs.fluid_network_pool_cache().unwrap();
    assert_eq!(
        cache.entries().count(),
        1,
        "shared network has exactly one cache entry after batch extend"
    );
    // Both tanks are in the observed set.
    let observed = cache.observed_tanks().to_vec();
    assert!(observed.contains(&t_a) && observed.contains(&t_b));
}
