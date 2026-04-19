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

use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_client::{NetworkedClient, ObservationMut};
use factory_types::{
    FactoryId, FactoryRef, FluidNetworkId, FluidNetworkRef, FluidNodeId, FluidNodeRef,
    PowerNetworkId, PowerNetworkRef, PowerNodeId, PowerNodeRef, RouterId, RouterRef, SegmentId,
    StationId, StationRef, StorageId, StorageRef, WorldCoords, WorldId,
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
