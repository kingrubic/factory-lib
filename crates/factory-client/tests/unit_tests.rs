//! Unit-style integration tests for `factory-client`.
//!
//! These tests were previously an in-crate `#[cfg(test)] mod tests` block
//! inside `crates/factory-client/src/lib.rs`. They were moved here so that
//! listen-host cases can use `factory_host::ListenHost` without the dev-dep
//! cycle that blocks in-crate tests from importing `factory-host` (factory-host
//! depends on factory-client, so a factory-client test that imports
//! factory-host would pull factory-client in twice with distinct type
//! identities — concrete error: "two versions of `RenderTick`"). Integration
//! tests are a separate compile target and are not affected.
//!
//! Every test that previously used `NetworkedClient::new_for_listen_host()` —
//! a constructor that built a `NetworkedClient` in `Running` state without
//! going through a networked welcome handshake — now uses
//! `factory_host::ListenHost::new()`, so the old "offline" tests actually
//! exercise the listen-host tick path (server tick → bitmap-driven render
//! cache sync). Networked-mode tests (those that used `NetworkedClient::new()`
//! plus a synthetic welcome) are unchanged.

use std::sync::Arc;

use factory_addon_types::encode_addon_frame;
use factory_client::factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_client::factory_core::production::FactoryArrays;
use factory_client::factory_core::utils::builders::SegmentBuilder;
use factory_client::factory_core::world::StorageSpec;
use factory_client::factory_core::world::segment::Segment;
use factory_client::{
    CancelError, ClientInput, ClientOutput, ClientState, NetworkedClient, RenderTick,
    SlotLimitConfig, WorldMutationError,
};
use factory_drone::SPATIAL_ADDON_TAG;
use factory_drone_protocol::{DroneSegmentOutputs, SpatialTick};
use factory_host::{ListenHost, LocalClientEvent};
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentIdMappings, SegmentMutationErrorKind, SegmentMutationRejected,
    SegmentMutationRequest, SegmentMutationScheduled, SegmentOp,
};
use factory_protocol::{CancellationReason, Cancelled, ScheduledMutationHandle};
use factory_server::{ClientHandle, ServerInput};
use factory_types::{
    FactoryGeneration, FactoryId, FactoryRef, PoweredEntityId, SegmentId, SlotLimitConfigId,
    StationGeneration, WorldId,
};

/// Creates an empty segment for testing.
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

#[test]
fn new_client_starts_in_awaiting_welcome() {
    let client = NetworkedClient::new();
    assert_eq!(client.state(), ClientState::AwaitingWelcome);
    assert_eq!(client.current_tick(), 0);
}

#[test]
fn listen_host_starts_at_tick_zero() {
    let client = ListenHost::new();
    // `ListenHost` has no user-visible `state()` — the in-process
    // local client is always running by construction. The observable
    // is the shared universe's tick counter.
    assert_eq!(client.current_tick(), 0);
}

#[test]
fn receive_welcome_transitions_to_running() {
    let mut client = NetworkedClient::new();

    let outputs = client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![factory_types::WorldId(0)],
        initial_tick: 0,
    });

    assert_eq!(client.state(), ClientState::Running);
    assert_eq!(outputs.len(), 1);
    assert!(matches!(outputs[0], ClientOutput::Ready));
}

#[test]
fn receive_universe_context_applies_state_and_overwrites_assigned_worlds() {
    // ReceiveUniverseContext applies the universe-tier payload
    // and OVERWRITES sim_state.assigned_worlds with ctx.assigned_worlds
    // (the universe-context path is the sole subscription-
    // delivery channel). Mirrors the server-side welcome flow: server
    // emits SendUniverseContext with the authoritative subscription set;
    // client's local mirror snaps to match.
    use factory_client::factory_core::world::{Universe, UniverseContext};
    use factory_drone::ActiveFlight;

    let mut client = NetworkedClient::new();
    let _ = client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![],
        initial_tick: 0,
    });

    // Build a context "from the server" — sim a small universe with a
    // research cap, then snapshot + stamp assigned_worlds the way
    // build_universe_context_snapshot would.
    let mut server = Universe::new_sequential();
    let server_world = server.add_world(factory_spatial::WorldCoords::new(7, 0, 0));
    server.set_research_cap(factory_types::ResearchTypeId(1), 99);

    // `assigned_worlds` lives on
    // the sibling `SpatialUniverseContext`, not `UniverseContext`.
    // Build both halves and feed them in the server's emission order
    // (spatial paired immediately with the core context — the two
    // appliers touch disjoint fields). Stamping `assigned_worlds` on
    // the spatial half achieves the identical client-side adoption.
    let server_spatial = factory_drone::SpatialSim::new();
    let ctx = server.universe_context_snapshot();
    let mut spatial = server_spatial.spatial_universe_context(&server);
    spatial.assigned_worlds = vec![server_world];

    let sp_outputs = client.process(ClientInput::ReceiveAddonUniverseContext {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&spatial),
    });
    assert!(
        sp_outputs.is_empty(),
        "spatial context apply produces no ClientOutput"
    );
    let outputs = client.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(ctx),
    });
    assert!(outputs.is_empty(), "context apply produces no ClientOutput");

    // assigned_worlds overwritten (UniverseContext is the
    // sole subscription-delivery channel).
    assert_eq!(
        client.assigned_worlds(),
        &[server_world],
        "context.assigned_worlds overwrites sim_state.assigned_worlds",
    );

    // Universe-tier state landed.
    let universe = client.universe();
    assert_eq!(
        universe.research_cap(factory_types::ResearchTypeId(1)),
        Some(99),
    );
    assert_eq!(universe.world_count(), 1);
    let _: Vec<&ActiveFlight> = client.spatial().active_flights().collect();
    let _ = UniverseContext::clone; // type is referenced via Box above
}

#[test]
fn receive_tick_produces_ack_and_completed() {
    let mut networked_client = NetworkedClient::new();
    networked_client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![factory_types::WorldId(0)],
        initial_tick: 0,
    });

    let outputs = networked_client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });

    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
    );
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::TickCompleted { .. }))
    );
}

#[test]
fn listen_host_tick_emits_tick_completed() {
    let mut client = ListenHost::new();
    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), empty_segment())
        .unwrap();

    let events = client.tick(vec![]);

    // The loopback emits a single `TickCompleted` event per tick.
    // Networked-mode `SendTickAck` is internal to the loopback and
    // not observable at the local-client boundary.
    assert!(
        events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::TickCompleted { .. }))
    );
}

#[test]
fn disconnected_input_changes_state() {
    let mut client = NetworkedClient::new();

    client.process(ClientInput::Disconnected);

    assert_eq!(client.state(), ClientState::Disconnected);
}

#[test]
fn tick_does_nothing_before_running() {
    let mut client = NetworkedClient::new();

    // Still in AwaitingWelcome
    let outputs = client.tick();
    assert!(outputs.is_empty());
}

#[test]
fn services_accessible() {
    let client = ListenHost::new();
    assert_eq!(client.services().belt_cache_count(), 0);
    assert_eq!(client.services().factory_cache_count(), 0);
}

#[test]
fn insert_segment_adds_to_world() {
    let mut client = ListenHost::new();

    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), empty_segment())
        .unwrap();

    assert_eq!(client.universe().segment_count(), 1);
}

// =========================================================================
// Power Mutation Cache Sync Tests
// =========================================================================

#[test]
fn detach_from_power_syncs_cache_immediately() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node with a generator
    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Create segment with a consumer factory on the power node
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 10, 1).with_power_consumer(power_node, 100))
        .build_for_world(client.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Observe the factory and run one tick to populate network satisfactions
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    // Verify factory has full power satisfaction in cache
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 1024);

    // Detach from power — should immediately sync cache
    client
        .detach_from_power(WorldId(0), PoweredEntityId::Factory(factory_ref))
        .unwrap();

    // Without calling tick(), the cache should reflect no power (satisfaction = 0)
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 0);
}

#[test]
fn attach_to_power_syncs_cache_immediately() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node with a generator
    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Create segment with an unpowered consumer factory
    let mut fb = FactoryBuilder::source(1, 1, 1);
    fb.power_role = factory_client::factory_types::PowerRole::consumer(100);
    let segment = SegmentBuilder::new().factory(fb).build();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Observe the factory and run one tick to populate network satisfactions
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    // Verify factory has 0 satisfaction (consumer, no network)
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 0);

    // Attach to power — should immediately sync cache
    client
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref), power_node)
        .unwrap();

    // Without calling tick(), the cache should reflect the network's satisfaction
    // (1024 = full power, since generator produces more than the single consumer needs)
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 1024);
}

#[test]
fn network_stats_consumption_reflects_attached_consumers() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node with a generator
    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Verify initial stats: no consumption
    let stats = client.power_node_stats(power_node).unwrap();
    assert_eq!(stats.consumption, 0, "no consumers attached yet");

    // Add a consumer factory (unpowered initially)
    let mut fb = FactoryBuilder::source(1, 1, 1);
    fb.power_role = factory_client::factory_types::PowerRole::consumer(100);
    let segment = SegmentBuilder::new().factory(fb).build();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Attach consumer to power — stats should now show consumption
    client
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref), power_node)
        .unwrap();

    let stats = client.power_node_stats(power_node).unwrap();
    assert_eq!(
        stats.consumption, 100,
        "consumption should reflect the attached consumer's power demand"
    );

    // Detach consumer — stats should return to 0
    client
        .detach_from_power(WorldId(0), PoweredEntityId::Factory(factory_ref))
        .unwrap();

    let stats = client.power_node_stats(power_node).unwrap();
    assert_eq!(
        stats.consumption, 0,
        "consumption should be 0 after detaching the consumer"
    );
}

#[test]
fn network_stats_consumption_via_add_segment() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node with a generator
    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Add segment with a consumer factory attached to the power node
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 200))
        .build_for_world(client.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    // Stats should show consumption from the factory added via add_segment
    let stats = client.power_node_stats(power_node).unwrap();
    assert_eq!(
        stats.consumption, 200,
        "consumption should reflect consumer added via add_segment"
    );
}

#[test]
fn network_stats_consumption_transfers_on_merge() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: generator + no consumers
    let node_a = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, node_a).unwrap();

    // Network B: consumer factory
    let node_b = client.add_power_node(WorldId(0));
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(node_b, 300))
        .build_for_world(client.universe(), WorldId(0));
    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), segment)
        .unwrap();

    // Before merge: network A has 0 consumption, network B has 300
    let stats_a = client.power_node_stats(node_a).unwrap();
    assert_eq!(stats_a.consumption, 0);
    let stats_b = client.power_node_stats(node_b).unwrap();
    assert_eq!(stats_b.consumption, 300);

    // Connect networks — merge B into A
    client.connect_power_nodes(node_a, node_b).unwrap();

    // After merge: merged network should have 300 consumption
    let stats = client.power_node_stats(node_a).unwrap();
    assert_eq!(
        stats.consumption, 300,
        "consumption should transfer during network merge"
    );
}

#[test]
fn connect_power_nodes_syncs_cache_immediately() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: has a generator (powered)
    let node_a = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, node_a).unwrap();

    // Network B: no generator (unpowered)
    let node_b = client.add_power_node(WorldId(0));

    // Create segment with a consumer factory on network B (no power)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 1).with_power_consumer(node_b, 100))
        .build_for_world(client.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe and tick to populate cache with 0 satisfaction
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 0);

    // Connect networks — factory merges into powered network
    client.connect_power_nodes(node_a, node_b).unwrap();

    // Without calling tick(), cache should reflect full satisfaction
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 1024);
}

#[test]
fn disconnect_power_nodes_syncs_cache_immediately() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two connected nodes forming one network
    let node_a = client.add_power_node(WorldId(0));
    let node_b = client.add_power_node(WorldId(0));
    client.connect_power_nodes(node_a, node_b).unwrap();

    // Generator only on node A's side
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, node_a).unwrap();

    // Factory as a consumer — no power_node_id yet (will attach to node B)
    let mut fb = FactoryBuilder::source(1, 1, 1);
    fb.power_role = factory_client::factory_types::PowerRole::consumer(100);
    let segment = SegmentBuilder::new().factory(fb).build();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Attach factory to node B (on the merged powered network)
    client
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref), node_b)
        .unwrap();

    // Observe and tick to populate cache with full satisfaction
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 1024);

    // Disconnect — splits network, factory on node_b side loses generator
    client.disconnect_power_nodes(node_a, node_b).unwrap();

    // Without calling tick(), cache should reflect 0 satisfaction
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 0);
}

// =========================================================================
// Power Topology + Execution Cache Sync Tests
// =========================================================================
// These tests verify that the factory cache reports correct power satisfaction
// after topology mutations with actively running (mid-cycle) factories.

#[test]
fn split_cache_reports_correct_satisfaction_after_execution() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two connected nodes, generator only on A
    let node_a = client.add_power_node(WorldId(0));
    let node_b = client.add_power_node(WorldId(0));
    client.connect_power_nodes(node_a, node_b).unwrap();

    let pg = client.add_passive_generator(WorldId(0), 200);
    client.attach_passive_generator(pg, node_a).unwrap();

    // Consumer factory on node_b
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe and run several ticks so factory is mid-cycle
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    // Verify factory is running with full power
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(entry.power_satisfaction(), 1024);

    // Split — factory on node_b loses generator
    client.disconnect_power_nodes(node_a, node_b).unwrap();

    // Without calling tick(): cache should immediately show 0
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        0,
        "Cache should immediately reflect 0 satisfaction after split"
    );

    // After one more tick: still 0
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        0,
        "Cache should still show 0 after tick post-split"
    );
}

/// Merging a well-powered network into an underpowered one should
/// immediately update the factory cache to reflect improved satisfaction.
///
/// Note: `sync_network_merge` does not transfer passive generators from
/// the absorbed network. The lower-ID network survives. We create the
/// generator-rich node first so its network survives with its generators.
#[test]
fn merge_cache_reports_improved_satisfaction_after_execution() {
    use factory_client::factory_core::power::POWER_SCALE;
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create node_b FIRST so it gets the lower PowerNetworkId.
    // Its network will survive the merge, preserving its 100W generator.
    let node_b = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 100);
    client.attach_passive_generator(pg, node_b).unwrap();

    // Node A: weak generator (50W), consumer needs 100W → 50%
    let node_a = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 50);
    client.attach_passive_generator(pg, node_a).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe and run — factory at 50% satisfaction
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        POWER_SCALE / 2,
        "Should be at 50% before merge"
    );

    // Merge: net_b (lower ID, 100W gen) absorbs net_a (higher ID, 50W gen lost).
    // Surviving network has 100W gen, 100W consumption → 100%.
    client.connect_power_nodes(node_a, node_b).unwrap();

    // Without calling tick(): cache should immediately reflect 100%
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        POWER_SCALE,
        "Cache should immediately reflect 100% after merge"
    );

    // After tick: still 100%
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        POWER_SCALE,
        "Cache should still show 100% after tick post-merge"
    );
}

// =========================================================================
// Tick-Based Satisfaction Cache Sync Tests
// =========================================================================
// These tests verify that the factory cache updates within one tick when
// power satisfaction changes via generator add/remove (NOT topology mutation).
// This exercises the CompositionDriver::run → satisfaction_changed_factories →
// sync_entities() path, which is distinct from the immediate sync path
// used by connect/disconnect_power_nodes.

/// Adding a generator between ticks should update the factory cache
/// on the very next tick (no stale data for more than 1 tick).
#[test]
fn cache_updates_within_one_tick_on_satisfaction_increase() {
    use factory_client::factory_core::power::POWER_SCALE;
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = client.add_power_node(WorldId(0));

    // Start with 50% satisfaction
    let pg = client.add_passive_generator(WorldId(0), 50);
    client.attach_passive_generator(pg, power_node).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe and run until factory is mid-cycle at 50%
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_id).unwrap().power_satisfaction(),
        POWER_SCALE / 2,
        "Should be at 50% before generator add"
    );

    // Add generator → satisfaction should jump to 100%
    let pg = client.add_passive_generator(WorldId(0), 50);
    client.attach_passive_generator(pg, power_node).unwrap();

    // ONE tick should be enough to update the cache
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_id).unwrap().power_satisfaction(),
        POWER_SCALE,
        "Cache must reflect 100% satisfaction within one tick of generator add"
    );
}

/// Removing a generator between ticks should update the factory cache
/// on the very next tick (no stale data for more than 1 tick).
#[test]
fn cache_updates_within_one_tick_on_satisfaction_decrease() {
    use factory_client::factory_core::power::POWER_SCALE;
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = client.add_power_node(WorldId(0));

    // Start with 100% satisfaction (two 50W generators = 100W total)
    let pg = client.add_passive_generator(WorldId(0), 50);
    client.attach_passive_generator(pg, power_node).unwrap();
    let gen_to_remove = client.add_passive_generator(WorldId(0), 50);
    client
        .attach_passive_generator(gen_to_remove, power_node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe and run at 100%
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_id).unwrap().power_satisfaction(),
        POWER_SCALE,
        "Should be at 100% before generator removal"
    );

    // Remove one 50W generator → satisfaction drops to 50%
    client
        .remove_passive_generator(WorldId(0), gen_to_remove)
        .unwrap();

    // ONE tick should be enough to update the cache
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_id).unwrap().power_satisfaction(),
        POWER_SCALE / 2,
        "Cache must reflect 50% satisfaction within one tick of generator removal"
    );
}

/// After a split, factory cache should report correct satisfaction for
/// both sides: 100% for the side with the generator, 0% for the side
/// without.
///
/// Passive generators live on the PowerNetwork object. After a split,
/// the original network (node_a's side) keeps its generators while the
/// new network (node_b's side) starts with none.
#[test]
fn split_cache_reports_correct_satisfaction_both_sides() {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two nodes, connected into one network
    let node_a = client.add_power_node(WorldId(0));
    let node_b = client.add_power_node(WorldId(0));
    client.connect_power_nodes(node_a, node_b).unwrap();

    // Generator on node_a (stays on node_a's side after split)
    let pg = client.add_passive_generator(WorldId(0), 200);
    client.attach_passive_generator(pg, node_a).unwrap();

    // Two consumers, one on each node
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(2, 1, 10).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_a = FactoryId::new(0);
    let factory_b = FactoryId::new(1);

    // Observe both and run
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_a, factory_b]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    // Both at 100% (200W gen / 200W cons)
    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(cache.get(factory_a).unwrap().power_satisfaction(), 1024);
    assert_eq!(cache.get(factory_b).unwrap().power_satisfaction(), 1024);

    // Split — node_a keeps generator, node_b gets nothing
    client.disconnect_power_nodes(node_a, node_b).unwrap();

    // Cache should immediately reflect the correct satisfaction for each side
    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_a).unwrap().power_satisfaction(),
        1024,
        "Factory A should have 100% after split (has generator)"
    );
    assert_eq!(
        cache.get(factory_b).unwrap().power_satisfaction(),
        0,
        "Factory B should have 0% after split (lost generator)"
    );

    // After tick: same values
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    assert_eq!(
        cache.get(factory_a).unwrap().power_satisfaction(),
        1024,
        "Factory A still 100% after tick"
    );
    assert_eq!(
        cache.get(factory_b).unwrap().power_satisfaction(),
        0,
        "Factory B still 0% after tick"
    );
}

/// When a fuel generator's network is absorbed into a consumer's network,
/// the consumer's cache should immediately reflect the improved satisfaction.
///
/// This is the tricky case: the consumer's network (lower ID) survives but
/// had 0% satisfaction. The merge transfers online_fuel_capacity, but
/// `satisfaction()` is a cached value that hasn't been recalculated yet.
/// The cache sync must see the updated satisfaction, not the stale value.
#[test]
fn fuel_generator_merge_cache_syncs_when_consumer_network_survives() {
    use factory_client::factory_core::power::POWER_SCALE;
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Consumer's node created FIRST → lower PowerNetworkId → survives merge
    let consumer_node = client.add_power_node(WorldId(0));
    // Generator's node created second → higher PowerNetworkId → absorbed
    let generator_node = client.add_power_node(WorldId(0));

    // Segment: fuel storage → generator (on generator_node)
    //          consumer (on consumer_node) → output storage
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, 100, 50) // fuel
        .factory(FactoryBuilder::sink(vec![(100, 1)], 5).with_power_producer(generator_node, 500))
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(consumer_node, 100))
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let consumer_factory_id = FactoryId::new(1);

    // Observe and run — generator starts consuming fuel on its isolated network
    client
        .services_mut()
        .set_observed_factories(segment_id, &[consumer_factory_id]);
    for _ in 0..20 {
        client.tick(vec![]);
    }

    // Consumer should have 0% (no generator on its network)
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(consumer_factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        0,
        "Consumer should have 0% before merge"
    );

    // Connect nodes — consumer's network survives, gains generator's fuel capacity
    client
        .connect_power_nodes(consumer_node, generator_node)
        .unwrap();

    // Without tick: cache should reflect improved satisfaction immediately
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(consumer_factory_id).unwrap();
    assert_eq!(
        entry.power_satisfaction(),
        POWER_SCALE,
        "Cache should immediately reflect 100% after fuel generator merge"
    );
}

// =========================================================================
// Fluid Network Cache Tests
// =========================================================================

/// When a fluid consumer network merges with a producer network,
/// the client cache should immediately reflect the improved satisfaction
/// without requiring an intervening tick.
#[test]
fn fluid_merge_cache_syncs_when_consumer_network_survives() {
    use factory_client::factory_core::fluid::FLUID_SCALE;
    use factory_client::factory_core::utils::builders::FactoryBuilder;

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = SegmentId::new(0, 0);

    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10_000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Segment: source factory with fluid input on consumer_node → output storage
    let tpc = 10u16;
    let vpc = 100u16;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(1, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(1 /* WATER */, vpc, 500),
        )
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    // Consumer's node created FIRST → lower FluidNetworkId → survives merge
    let (consumer_node, _consumer_net) = client.add_fluid_node(segment_id).unwrap();
    client.add_tank(consumer_node, 100_000).unwrap();

    // Producer's node created second → higher FluidNetworkId → absorbed
    let (producer_node, _producer_net) = client.add_fluid_node(segment_id).unwrap();
    let src = client.add_passive_fluid_source(segment_id, 500).unwrap();
    client
        .attach_passive_fluid_source(segment_id, src, producer_node.local)
        .unwrap();
    client.add_tank(producer_node, 100_000).unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);
    client
        .connect_fluid_input(factory_ref, 0, consumer_node)
        .unwrap();

    // Observe and run — factory is on consumer network (no source)
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..20 {
        client.tick(vec![]);
    }

    // Consumer should have 0% fluid satisfaction (no source on its network)
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.fluid_satisfaction(),
        0,
        "Consumer should have 0% fluid satisfaction before merge"
    );

    // Connect nodes — consumer's network survives, gains producer's passive source + pool
    client
        .connect_fluid_nodes(consumer_node, producer_node)
        .unwrap();

    // Without tick: cache should reflect improved satisfaction immediately
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.fluid_satisfaction(),
        FLUID_SCALE,
        "Cache should immediately reflect 100% fluid satisfaction after merge"
    );
}

/// A mixed-input factory observable via client cache should not show
/// production when fluid is unavailable.
#[test]
fn mixed_input_factory_no_progress_without_fluid_client() {
    use factory_client::factory_core::utils::builders::FactoryBuilder;

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_id = SegmentId::new(0, 0);

    let power_node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10_000);
    client.attach_passive_generator(pg, power_node).unwrap();

    // Segment: item storage → processor (needs items + fluid) → output storage
    let tpc = 5u16;
    let vpc = 50u16;
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, 100, 50) // item input
        .factory(
            FactoryBuilder::processor(vec![(100, 1)], vec![(200, 1)], tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(1 /* WATER */, vpc, 500),
        )
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(0, 1)
        .build_for_world(client.universe(), WorldId(0));

    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    // Fluid network with tank but NO source and NO pool
    let (fluid_node, _fluid_net) = client.add_fluid_node(segment_id).unwrap();
    client.add_tank(fluid_node, 10_000).unwrap();

    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);
    client
        .connect_fluid_input(factory_ref, 0, fluid_node)
        .unwrap();

    // Observe and run
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..100 {
        client.tick(vec![]);
    }

    // Factory should have 0% fluid satisfaction
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();
    assert_eq!(
        entry.fluid_satisfaction(),
        0,
        "Factory should have 0% fluid satisfaction with no source"
    );

    // Output storage should be empty — factory shouldn't have produced
    let seg = client.universe().segment(segment_id).unwrap();
    let seg = seg.lock().unwrap();
    let output_items = seg.storages()[1].total_item_count();
    assert_eq!(
        output_items, 0,
        "Factory with items but NO fluid should not produce, got {output_items}"
    );
}

// =========================================================================
// Active Power Buffer Cache Tests
// =========================================================================

#[test]
fn observe_active_buffer_populates_cache() {
    let mut client = ListenHost::new();

    let node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 1000);
    client.attach_passive_generator(pg, node).unwrap();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client.attach_active_power_buffer(buf, node).unwrap();

    // Observe — should immediately sync
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_active_power_buffer(buf);

    let cache = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap();
    let entry = cache.get(buf).unwrap();
    assert_eq!(entry.capacity(), 10240);
    // Before any tick runs, charge is 0
    assert_eq!(entry.charge(RenderTick::at_tick(0)) as u64, 0);
}

#[test]
fn active_buffer_cache_syncs_on_tick() {
    let mut client = ListenHost::new();

    let node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10000);
    client.attach_passive_generator(pg, node).unwrap();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client.attach_active_power_buffer(buf, node).unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_active_power_buffer(buf);

    // Run one tick — buffer charges
    client.tick(vec![]);

    let cache = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap();
    let entry = cache.get(buf).unwrap();
    let charge = entry.charge(RenderTick::at_tick(client.current_tick()));
    assert!(charge > 0.0, "Buffer should have charged after one tick");
}

#[test]
fn active_buffer_cache_interpolates_between_ticks() {
    let mut client = ListenHost::new();

    let node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10000);
    client.attach_passive_generator(pg, node).unwrap();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client.attach_active_power_buffer(buf, node).unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_active_power_buffer(buf);

    client.tick(vec![]);

    let tick = client.current_tick();
    let cache = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap();
    let entry = cache.get(buf).unwrap();

    let at_tick = entry.charge(RenderTick::at_tick(tick));
    let mid_tick = entry.charge(RenderTick::new(tick, 0.5));

    // Mid-tick should be higher than at-tick (buffer is charging)
    assert!(
        mid_tick > at_tick,
        "Interpolated charge at mid-tick ({mid_tick}) should exceed charge at tick ({at_tick})"
    );
}

#[test]
fn drain_resyncs_active_buffer_cache() {
    let mut client = ListenHost::new();

    let node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10000);
    client.attach_passive_generator(pg, node).unwrap();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client.attach_active_power_buffer(buf, node).unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_active_power_buffer(buf);

    // Run several ticks to accumulate charge
    for _ in 0..20 {
        client.tick(vec![]);
    }

    let tick = client.current_tick();
    let charge_before = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap()
        .get(buf)
        .unwrap()
        .charge(RenderTick::at_tick(tick));
    assert!(
        charge_before > 500.0,
        "Should have accumulated significant charge"
    );

    // Drain some energy
    client
        .drain_active_power_buffer(WorldId(0), buf, 500)
        .unwrap();

    // Cache should immediately reflect the lower charge
    let charge_after = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap()
        .get(buf)
        .unwrap()
        .charge(RenderTick::at_tick(tick));
    assert!(
        charge_after < charge_before - 400.0,
        "Cache charge ({charge_after}) should be ~500 less than before ({charge_before})"
    );
}

#[test]
fn remove_active_buffer_cleans_up_cache() {
    let mut client = ListenHost::new();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_active_power_buffer(buf);

    assert!(
        client
            .client()
            .services()
            .active_power_buffer_cache(WorldId(0))
            .unwrap()
            .get(buf)
            .is_some()
    );

    client.remove_active_power_buffer(WorldId(0), buf).unwrap();

    let cache = client
        .client()
        .services()
        .active_power_buffer_cache(WorldId(0))
        .unwrap();
    assert!(cache.get(buf).is_none());
    assert!(!cache.is_observed(buf));
}

#[test]
fn unobserved_buffer_not_in_cache() {
    let mut client = ListenHost::new();

    let node = client.add_power_node(WorldId(0));
    let pg = client.add_passive_generator(WorldId(0), 10000);
    client.attach_passive_generator(pg, node).unwrap();

    let buf = client.add_active_power_buffer(WorldId(0), 10240, 100);
    client.attach_active_power_buffer(buf, node).unwrap();

    // Don't observe — run ticks
    client.tick(vec![]);
    client.tick(vec![]);

    // Cache should have no entry for this buffer — unobserved APBs create
    // no per-world cache entry, so `active_power_buffer_cache()` may return
    // None or a cache without this buf.
    assert!(
        client
            .client()
            .services()
            .active_power_buffer_cache(WorldId(0))
            .is_none_or(|c| c.get(buf).is_none())
    );
}

#[test]
fn set_observed_replaces_observation_set() {
    let mut client = ListenHost::new();

    let buf_a = client.add_active_power_buffer(WorldId(0), 1000, 10);
    let buf_b = client.add_active_power_buffer(WorldId(0), 2000, 20);

    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_active_power_buffers(&[buf_a, buf_b]);
    {
        let cache = client
            .client()
            .services()
            .active_power_buffer_cache(WorldId(0))
            .unwrap();
        assert!(cache.is_observed(buf_a));
        assert!(cache.is_observed(buf_b));
    }

    // Replace with only buf_b
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_active_power_buffers(&[buf_b]);
    {
        let cache = client
            .client()
            .services()
            .active_power_buffer_cache(WorldId(0))
            .unwrap();
        assert!(!cache.is_observed(buf_a));
        assert!(cache.is_observed(buf_b));
    }
}

// =========================================================================
// Mutation Request Tests
// =========================================================================

fn setup_networked_client() -> (NetworkedClient, SegmentId) {
    let mut client = NetworkedClient::new();
    let segment_id = SegmentId::new(0, 0);
    let world_id = factory_types::WorldId(0);

    client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![world_id],
        initial_tick: 0,
    });
    client
        .host_mut()
        .universe_mut()
        .insert_segment(world_id, segment_id, empty_segment())
        .unwrap();

    (client, segment_id)
}

#[test]
fn resync_complete_terminator_clears_awaiting_resync() {
    // `ReceiveResyncComplete` is the terminator
    // that flips `awaiting_resync` back to false. After it lands, the
    // local player-input gate no longer rejects.
    use factory_client::WorldMutationError;
    use factory_client::factory_core::world::Universe;

    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);
    // setup_networked_client pre-assigns world 0; subscribe to a
    // *new* world to trip awaiting_resync via the auto-RequestResync
    // path (handle_world_subscribed_inner only fires when newly_subscribed).
    let extra_world = factory_types::WorldId(99);

    let ack_outputs = client.process(ClientInput::ReceiveWorldSubscribed(
        factory_protocol::WorldSubscribed {
            request_id: factory_types::ClientRequestId(1),
            world_id: extra_world,
        },
    ));
    assert!(
        ack_outputs.iter().any(|o| matches!(
            o,
            ClientOutput::RequestResync {
                world_subset: Some(_),
                ..
            }
        )),
        "subscribe-driven path must auto-emit RequestResync",
    );

    // Before terminator: 2H gate blocks player input.
    let blocked = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![]);
    assert!(matches!(blocked, Err(WorldMutationError::AwaitingResync)));

    // Send a UniverseContext from a fresh server universe so the
    // client has something to apply.
    let mut server = Universe::new_sequential();
    let _w = server.add_world(factory_spatial::WorldCoords::default());
    let ctx = server.universe_context_snapshot();
    let _ = client.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(ctx),
    });

    // ResyncComplete: drains buffer + clears the flag.
    let _ = client.process(ClientInput::ReceiveResyncComplete {
        at_tick: 0,
        worlds: vec![world_id],
        assigned_worlds: vec![world_id],
        kind: factory_protocol::ResyncKind::Full,
    });

    // After the terminator: 2H gate releases. The mutation goes
    // through (or hits some other error, but NOT AwaitingResync).
    let after = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        );
    assert!(
        !matches!(after, Err(WorldMutationError::AwaitingResync)),
        "after ResyncComplete the AwaitingResync gate must release; got {after:?}",
    );
}

#[test]
fn awaiting_resync_rejects_player_mutation_client_side() {
    // The local gate blocks `request_segment` while the
    // client is in `AwaitingResync`. Use the existing D1-era
    // auto-resync-on-fresh-subscribe path to flip the flag, then
    // assert the gate fires.
    use factory_client::{SubscribeError, WorldMutationError};

    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);
    let new_world = factory_types::WorldId(99);

    // Subscribe to a fresh world — server acks → handle_world_subscribed_inner
    // auto-sets `awaiting_resync = true` and emits a RequestResync.
    let ack_outputs = client.process(ClientInput::ReceiveWorldSubscribed(
        factory_protocol::WorldSubscribed {
            request_id: factory_types::ClientRequestId(1),
            world_id: new_world,
        },
    ));
    assert!(
        ack_outputs.iter().any(|o| matches!(
            o,
            ClientOutput::RequestResync { local_checksum, .. } if local_checksum.is_none()
        )),
        "fresh subscribe must auto-emit RequestResync",
    );

    // Now the awaiting_resync flag is set. request_segment must fail.
    let err = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, WorldMutationError::AwaitingResync));

    // Subscribe gate fires too.
    let subscribe_err = client.subscribe_world(new_world).unwrap_err();
    assert!(matches!(subscribe_err, SubscribeError::AwaitingResync));

    // Unsubscribe gate also fires.
    let unsubscribe_err = client.unsubscribe_world(new_world).unwrap_err();
    assert!(matches!(unsubscribe_err, SubscribeError::AwaitingResync));
}

#[test]
fn request_mutation_emits_send_request() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let ack = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap();
    let (request_id, outputs) = (ack.request_id, ack.outputs);

    assert_eq!(request_id, 0);
    assert_eq!(outputs.len(), 1);
    assert!(matches!(
        &outputs[0],
        ClientOutput::SendSegmentMutationRequest(req) if req.request_id == 0
    ));
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .pending_count(),
        1
    );
}

#[test]
fn request_mutation_increments_ids() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let id1 = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;
    let id2 = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;
    let id3 = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    assert_eq!(id1, 0);
    assert_eq!(id2, 1);
    assert_eq!(id3, 2);
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .pending_count(),
        3
    );
}

#[test]
fn mutation_scheduled_emits_accepted_for_own_request() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    let outputs = client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle: factory_protocol::ScheduledMutationHandle(1),
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    assert!(outputs.iter().any(|o| matches!(
        o,
        ClientOutput::SegmentMutationAccepted {
            request_id: rid,
            apply_at_tick: 2,
        } if *rid == request_id
    )));
    let mut world = client.world_mut(world_id).unwrap();
    let mutations = world.mutations();
    assert_eq!(mutations.pending_count(), 0);
    assert_eq!(mutations.scheduled_segment_count(), 1);
}

#[test]
fn mutation_scheduled_no_output_for_others_request() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    // Receive a scheduled mutation we didn't request (from another client)
    let outputs = client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id: 999,
            handle: factory_protocol::ScheduledMutationHandle(2),
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                7,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    // No SegmentMutationAccepted output since this isn't our request
    assert!(outputs.is_empty());
    // But still queued for application
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .scheduled_segment_count(),
        1
    );
}

#[test]
fn mutation_scheduled_does_not_match_pending_from_other_client_when_id_set() {
    // Regression: without strict origin matching, if my client has a
    // pending `request_id = 0` in-flight AND another client's mutation
    // with `request_id = 0` + `origin: Client(other)` is broadcast, my
    // `handle_segment_mutation_scheduled` would false-positive the pending
    // lookup and emit a spurious `SegmentMutationAccepted` for someone else's
    // mutation. The fix: set my own `ClientId` and require
    // `origin == Client(my_id)` before consuming the pending entry.
    let (mut client, segment_id) = setup_networked_client();
    client.set_client_id(factory_protocol::ClientId(42));

    // Simulate my-pending `request_id = 0` (we can't easily get one via
    // the normal submission path without matching id-allocation, so
    // force-mirror via a direct submit — first submission allocates 0).
    let world_id = WorldId(0);
    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;
    assert_eq!(
        request_id, 0,
        "first submit should get request_id = 0 from the fresh counter"
    );

    // Someone else's broadcast arrives with the same request_id but a
    // different client origin.
    let outputs = client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id: 0,
            handle: factory_protocol::ScheduledMutationHandle(99),
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                7,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    // Must NOT emit SegmentMutationAccepted — the pending entry belongs to us,
    // not to client 7.
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::SegmentMutationAccepted { .. })),
        "strict origin match should suppress spurious SegmentMutationAccepted, got {:?}",
        outputs
    );
    // Our pending entry must still be intact.
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .pending_count(),
        1
    );
}

#[test]
fn mutation_rejected_emits_rejected_output() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    let outputs = client.process(ClientInput::ReceiveSegmentMutationRejected(
        SegmentMutationRejected {
            request_id,
            error: SegmentMutationErrorKind::SegmentNotAssigned,
        },
    ));

    assert!(outputs.iter().any(|o| matches!(
        o,
        ClientOutput::SegmentMutationRejected { request_id: rid, .. } if *rid == request_id
    )));
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .pending_count(),
        0
    );
}

#[test]
fn mutation_rejected_for_unknown_request_ignored() {
    let (mut client, _segment_id) = setup_networked_client();

    let outputs = client.process(ClientInput::ReceiveSegmentMutationRejected(
        SegmentMutationRejected {
            request_id: 999,
            error: SegmentMutationErrorKind::SegmentNotAssigned,
        },
    ));

    assert!(outputs.is_empty());
}

#[test]
fn mutation_cancelled_removes_scheduled_entry_and_emits_output() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);
    let handle = ScheduledMutationHandle(77);

    // Seed the client's scheduled queue by receiving a SegmentMutationScheduled.
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id: 0,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Server,
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 5,
        },
    ));
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .scheduled_segment_count(),
        1
    );

    // Cancelled defers to `cancel_at_tick`. Receipt
    // queues; the per-tick drain (sim phase + post-sync) removes the
    // entry and emits ClientOutput::Cancelled at the queued tick.
    let cancel_at_tick = client.current_tick() + 1;
    let outputs_on_receipt = client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle,
        reason: CancellationReason::ServerRequested,
        cancel_at_tick,
    }));
    assert!(
        outputs_on_receipt.is_empty(),
        "receipt-only: no Cancelled emit until cancel_at_tick drains; got {:?}",
        outputs_on_receipt
    );

    // Drive a tick to the cancel_at_tick — the drain fires.
    let outputs = client.process(ClientInput::ReceiveTick {
        tick: cancel_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::Cancelled {
                handle: h,
                reason: CancellationReason::ServerRequested,
            } if *h == handle
        )),
        "expected Cancelled output after drain tick, got {:?}",
        outputs
    );
    assert_eq!(
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .scheduled_segment_count(),
        0,
        "cancelled entry must leave the scheduled queue"
    );
}

#[test]
fn mutation_cancelled_for_unknown_handle_drops_silently() {
    let (mut client, _segment_id) = setup_networked_client();

    // Explicit cancels (ServerRequested / ClientRequested)
    // for an unknown handle drop silently: receipt queues; drain at
    // cancel_at_tick finds no handle; nothing surfaces. Verify both
    // receipt-empty and drain-empty.
    let cancel_at_tick = client.current_tick() + 1;
    let outputs_on_receipt = client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle: ScheduledMutationHandle(12345),
        reason: CancellationReason::ServerRequested,
        cancel_at_tick,
    }));
    assert!(
        outputs_on_receipt.is_empty(),
        "receipt-only: no emit; got {:?}",
        outputs_on_receipt
    );

    let outputs = client.process(ClientInput::ReceiveTick {
        tick: cancel_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        outputs
            .iter()
            .all(|o| !matches!(o, ClientOutput::Cancelled { .. })),
        "drain at cancel_at_tick: no Cancelled emit for unknown explicit handle; got {:?}",
        outputs
    );
}

#[test]
fn apply_failed_cancelled_for_unknown_handle_still_emits_event() {
    let (mut client, _segment_id) = setup_networked_client();

    // ApplyFailed broadcasts can arrive AFTER the client has already
    // drained the scheduled entry locally (in lockstep the client's own
    // apply fires at the same tick as the server's). The handle is
    // unknown to the scheduled queue, but the signal is still useful
    // as a desync/debug breadcrumb — so the event surfaces to the game
    // layer regardless of whether the queue still carries the handle.
    // Receipt queues; drain at cancel_at_tick fires the
    // ApplyFailed event even when the handle was already drained
    // locally.
    let cancel_at_tick = client.current_tick() + 1;
    let outputs_on_receipt = client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle: ScheduledMutationHandle(54321),
        reason: CancellationReason::ApplyFailed,
        cancel_at_tick,
    }));
    assert!(
        outputs_on_receipt.is_empty(),
        "receipt-only: no emit; got {:?}",
        outputs_on_receipt
    );

    let outputs = client.process(ClientInput::ReceiveTick {
        tick: cancel_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::Cancelled {
                handle: h,
                reason: CancellationReason::ApplyFailed,
            } if h.0 == 54321
        )),
        "ApplyFailed cancel should emit event even when handle is unknown; got {:?}",
        outputs
    );
}

/// Verifies that a mutation submitted via the server with a 3-tick apply
/// delay is applied on the third tick and not earlier. Exercises the
/// server-side `pending_segment_mutations` queue (the `ListenHost` equivalent of
/// the old client-side `scheduled_mutations` path).
#[test]
fn scheduled_mutation_applied_at_correct_tick() {
    let mut client = ListenHost::with_min_apply_latency(3);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(client.universe(), WorldId(0));
    let segment_id = client.add_segment(WorldId(0), segment).unwrap();

    assert_eq!(client.storage_count(segment_id), Some(1));

    // Connect + subscribe a synthetic client so the server accepts
    // mutations on this segment (mutation gating requires client
    // ownership of the world that owns the segment).
    let handle = ClientHandle(1);
    let _ = client
        .server_view()
        .process(ServerInput::ClientConnected { client: handle });
    let _ = client
        .server_view()
        .process(ServerInput::ClientSubscribeWorld {
            client: handle,
            request: factory_protocol::SubscribeWorld {
                request_id: factory_types::ClientRequestId(0),
                world_id: factory_types::WorldId(0),
            },
        });

    // Submit a mutation via the server path. With min_apply_latency = 3
    // it will be scheduled for apply_at_tick = current + 3.
    client.server_view().process(ServerInput::ClientMutation {
        client: handle,
        request: SegmentMutationRequest {
            request_id: 0,
            segment_id,
            operations: vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, cfg),
            }],
        },
    });

    // Tick 1: mutation should NOT be applied yet (apply_at_tick = 3, drain
    // point is current+1 = 1).
    client.tick(vec![]);
    assert_eq!(client.storage_count(segment_id), Some(1));

    // Tick 2: still NOT applied (drain point is current+1 = 2).
    client.tick(vec![]);
    assert_eq!(client.storage_count(segment_id), Some(1));

    // Tick 3: drain point is 3, mutation applies.
    client.tick(vec![]);
    assert_eq!(client.storage_count(segment_id), Some(2));
}

#[test]
fn segment_mutations_applied_output_forwarded_from_server() {
    let (mut client, segment_id) = setup_networked_client();

    let applied = AppliedSegmentMutation {
        request_id: 42,
        handle: ScheduledMutationHandle::new(0, 1),
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };

    let outputs = client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });

    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ClientOutput::SegmentMutationApplied(a) if a.request_id == 42))
    );
}

// =============================================================================
// WorldMutator::cancel — Shape 1 (cancel by request_id)
// =============================================================================

#[test]
fn cancel_unknown_request_id_returns_error_and_emits_no_wire() {
    let (mut client, _segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let result = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .cancel(0xdead_beef);

    match result {
        Err(CancelError::UnknownRequestId { request_id }) => {
            assert_eq!(request_id, 0xdead_beef);
        }
        other => panic!("expected UnknownRequestId, got {other:?}"),
    }
}

#[test]
fn cancel_before_scheduled_broadcast_returns_not_yet_scheduled() {
    // Submit a mutation, then attempt to cancel before the server's
    // `SegmentMutationScheduled` broadcast arrives — the client can't know the
    // handle yet, so cancel returns `NotYetScheduled` and emits no
    // wire envelope.
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    let result = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .cancel(request_id);

    match result {
        Err(CancelError::NotYetScheduled { request_id: rid }) => {
            assert_eq!(rid, request_id);
        }
        other => panic!("expected NotYetScheduled, got {other:?}"),
    }
}

#[test]
fn cancel_known_request_id_emits_wire_envelope() {
    // Submit a mutation, fake a ReceiveSegmentMutationScheduled with a
    // server-allocated handle so the client's scheduled queue and
    // request_to_handle map are populated, then cancel by request_id.
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 1);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 5,
        },
    ));

    let outputs = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .cancel(request_id)
        .expect("known request_id, cancel succeeds");

    assert_eq!(outputs.len(), 1);
    match &outputs[0] {
        ClientOutput::SendCancelScheduledMutation(msg) => {
            assert_eq!(msg.handle, handle);
        }
        other => panic!("expected SendCancelScheduledMutation, got {other:?}"),
    }
}

#[test]
fn cancel_does_not_optimistically_clear_local_queue() {
    // The local scheduled queue stays populated after cancel — the
    // server's broadcast `Cancelled` is the authoritative
    // teardown signal (tested separately).
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![])
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 2);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 5,
        },
    ));

    let scheduled_count_before = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .scheduled_segment_count();
    assert_eq!(scheduled_count_before, 1);

    let _ = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .cancel(request_id)
        .expect("cancel emits wire");

    let scheduled_count_after = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .scheduled_segment_count();
    assert_eq!(
        scheduled_count_after, 1,
        "cancel must not optimistically clear local queue"
    );
}

#[test]
fn factory_cache_entry_sync_from_segment_returns_false_for_invalid_id() {
    use factory_client::{FactoryCacheEntry, SyncFromSegment};
    use factory_core::logistics::SlotLimitConfigRegistry;

    let segment = empty_segment();
    let registry = SlotLimitConfigRegistry::with_unlimited().0;
    let mut entry = FactoryCacheEntry::default();
    let stale_id = FactoryId::new(99);

    assert!(
        !entry.sync_from_segment(stale_id, &segment, &registry, 0),
        "sync_from_segment must return false for ids absent from factory_arrays \
         so EntityCache::sync_from_segment prunes them",
    );
    // Default sentinel must survive a no-op sync — fluid_satisfaction
    // stays at 1024 (the "no fluid inputs" default), satisfaction stays 0.
    assert_eq!(entry.fluid_satisfaction(), 1024);
    assert_eq!(entry.power_satisfaction(), 0);
    assert_eq!(entry.sync_tick(), 0);
}

#[test]
fn fluid_buffer_cache_entry_sync_from_segment_returns_false_for_invalid_id() {
    use factory_client::{FluidBufferCacheEntry, SyncFromSegment};
    use factory_core::logistics::SlotLimitConfigRegistry;

    let segment = empty_segment();
    let registry = SlotLimitConfigRegistry::with_unlimited().0;
    let mut entry = FluidBufferCacheEntry::default();
    let stale_id = FactoryId::new(99);

    assert!(
        !entry.sync_from_segment(stale_id, &segment, &registry, 0),
        "sync_from_segment must return false for ids absent from factory_arrays \
         so EntityCache::sync_from_segment prunes them",
    );
    assert_eq!(entry.consumer_count(), 0);
    assert_eq!(entry.producer_count(), 0);
    assert_eq!(entry.sync_tick(), 0);
}

#[test]
fn factory_buffer_state_cache_entry_sync_from_segment_returns_false_for_invalid_id() {
    use factory_client::{FactoryBufferStateCacheEntry, SyncFromSegment};
    use factory_core::logistics::SlotLimitConfigRegistry;

    let segment = empty_segment();
    let registry = SlotLimitConfigRegistry::with_unlimited().0;
    let mut entry = FactoryBufferStateCacheEntry::default();
    let stale_id = FactoryId::new(99);

    assert!(
        !entry.sync_from_segment(stale_id, &segment, &registry, 0),
        "sync_from_segment must return false for ids absent from factory_arrays \
         so EntityCache::sync_from_segment prunes them",
    );
    assert!(entry.inputs().is_empty());
    assert!(entry.outputs().is_empty());
    assert_eq!(entry.sync_tick(), 0);
}

#[test]
fn observed_storage_state_carries_slot_limit_config_id() {
    // Storage cache extension regression: `ObservedStorageState` must
    // carry the storage's `slot_limit_config_id` so render-overlay
    // prediction can resolve per-item-type stack limits without
    // locking the segment. The field flows through
    // `Storage::observe()` and `Segment::storage_info()` to
    // `StorageCacheEntry::slot_limit_config_id()`.
    use factory_client::factory_core::logistics::{
        SlotLimitConfig, SlotLimitConfigRegistry, Storage,
    };
    use factory_client::factory_types::SlotLimitConfigId;

    let mut registry = SlotLimitConfigRegistry::new();
    let cfg = registry.add(SlotLimitConfig::new(50));
    let storage = Storage::new(10, cfg);
    let observed = storage.observe(factory_client::factory_types::StorageId::new(0));
    assert_eq!(
        observed.slot_limit_config_id, cfg,
        "Storage::observe must populate slot_limit_config_id",
    );

    let unset_observed = factory_client::factory_core::logistics::ObservedStorageState::default();
    assert_eq!(
        unset_observed.slot_limit_config_id,
        SlotLimitConfigId::NONE,
        "Default ObservedStorageState uses SlotLimitConfigId::NONE sentinel",
    );
}

// =============================================================================
// PendingConstructions registry — submit / schedule / apply / reject /
// snapshot rehydration lifecycle.
// =============================================================================

#[test]
fn pending_constructions_capture_at_submit() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
                },
                SegmentOp::AddFluidNode,
            ],
        )
        .unwrap()
        .request_id;

    let registry = client.services().pending_constructions();
    let entries: Vec<_> = registry.iter().collect();
    assert_eq!(entries.len(), 2, "both Add* ops captured");
    assert_eq!(entries[0].key.request_id, request_id);
    assert_eq!(entries[0].key.op_index, 0);
    assert_eq!(entries[0].handle, None, "no handle pre-broadcast");
    assert!(matches!(
        entries[0].spec,
        factory_client::pending_constructions::ConstructionSpec::Storage(_),
    ));
    assert_eq!(entries[1].key.op_index, 1);
    assert!(matches!(
        entries[1].spec,
        factory_client::pending_constructions::ConstructionSpec::FluidNode,
    ));
}

#[test]
fn pending_constructions_skip_non_add_ops() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::ClearFactoryRecipe {
                factory: factory_client::factory_core::world::FactoryIdRef::External {
                    id: FactoryId(0),
                    generation: FactoryGeneration::ZERO,
                },
            }],
        )
        .unwrap();

    assert!(
        client.services().pending_constructions().is_empty(),
        "non-Add ops must not produce registry entries",
    );
}

#[test]
fn pending_constructions_handle_bound_on_scheduled_broadcast() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 7);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let entries: Vec<_> = client.services().pending_constructions().iter().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].handle, Some(handle));
}

#[test]
fn pending_constructions_dropped_on_applied_mutation() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap()
        .request_id;
    assert_eq!(client.services().pending_constructions().iter().count(), 1);

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 11);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };
    client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });

    assert!(
        client.services().pending_constructions().is_empty(),
        "applied mutation drops the registry entry",
    );
}

#[test]
fn pending_constructions_not_dropped_by_cross_client_request_id_collision() {
    // The apply-drop is handle-matched, not request_id-matched. `request_id`
    // is client-local (counters start at 0), so a broadcast
    // `AppliedSegmentMutation` from ANOTHER originator routinely shares our
    // entry's request_id but carries a different (globally-unique) handle.
    // Our in-flight construction must survive that collision and only drop
    // on the apply whose handle matches the one we bound at schedule time.
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap()
        .request_id;

    // Bind OUR handle for this request at schedule time.
    let our_handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 7);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle: our_handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));
    assert_eq!(client.services().pending_constructions().iter().count(), 1);

    // A DIFFERENT originator's apply, same request_id, different handle.
    let other_handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 999);
    let foreign_applied = AppliedSegmentMutation {
        request_id,
        handle: other_handle,
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };
    client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![foreign_applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert_eq!(
        client.services().pending_constructions().iter().count(),
        1,
        "cross-client apply with a colliding request_id must NOT drop our ghost",
    );

    // Our own apply (matching handle) drops it.
    let ours_applied = AppliedSegmentMutation {
        request_id,
        handle: our_handle,
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };
    client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![ours_applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        client.services().pending_constructions().is_empty(),
        "the matching-handle apply drops our ghost",
    );
}

#[test]
fn pending_constructions_dropped_on_mutation_rejected() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap()
        .request_id;
    assert_eq!(client.services().pending_constructions().iter().count(), 1);

    client.process(ClientInput::ReceiveSegmentMutationRejected(
        SegmentMutationRejected {
            request_id,
            error: SegmentMutationErrorKind::SegmentNotAssigned,
        },
    ));

    assert!(
        client.services().pending_constructions().is_empty(),
        "rejected request drops the registry entry",
    );
}

#[test]
fn pending_constructions_dropped_on_mutation_cancelled() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
        )
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 13);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    // Receipt queues; drain at cancel_at_tick removes
    // both the scheduled entry and the pending-construction
    // registration.
    let cancel_at_tick = client.current_tick() + 1;
    client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle,
        reason: CancellationReason::ClientRequested,
        cancel_at_tick,
    }));
    client.process(ClientInput::ReceiveTick {
        tick: cancel_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });

    assert!(
        client.services().pending_constructions().is_empty(),
        "cancelled mutation drops the registry entry",
    );
}

// Note: the resync rehydration half of the lifecycle (the bundle
// install re-pushing our own pending `Add*` ops, origin-filtered) is
// covered end-to-end in `factory-server`'s
// `client_server_integration.rs`
// (`full_resync_rehydrates_pending_constructions`) — it needs a real
// server to cut a snapshot whose `pending_segment_mutations` is
// non-empty.

/// `bundle_replay_dropped_by_tick_cursor` — exercises bundle-level
/// tick replay rejection.
///
/// A client that has applied a `ServerTick` for tick=N must drop any
/// later bundle whose `tick <= last_drone_apply_tick`. We drive this
/// through `NetworkedClient::process(ReceiveTick)` with a fresh
/// envelope on tick=2, then re-deliver the same payload on tick=2
/// (same tick number → must be dropped) and on tick=1 (older →
/// must be dropped).
///
/// Standalone construction (`new_standalone`) builds a server-mode
/// client universe so the segment's pre-phase actually drains the
/// queued cargo into the destination slot — the assertion is a
/// state-after observation, not a queue-content check.
#[test]
fn bundle_replay_dropped_by_tick_cursor() {
    use factory_client::factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_client::factory_core::world::StationSpec;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_spatial::DroneModeConfig;
    use factory_spatial::{GlobalPosition, LocalCoords, WorldCoords};
    use factory_types::{
        DroneNetworkId, FlightId, ItemType, RequestId, StationId, StationRef, StationSlotId,
        TransportMode,
    };

    const ITEM_X: ItemType = 1;

    let mut client = NetworkedClient::new_standalone();
    let world_id = WorldId(0);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = client.add_drone_network();
    let coords = GlobalPosition::new(WorldCoords::default(), LocalCoords::new(0, 0));
    let station_cfg = StationConfig::new(vec![StationSlotConfig::demand(ITEM_X, 100)], cfg);

    // A station-bearing bare
    // `commit_default` panics. Build the segment empty, attach it
    // through the client (which seeds the paired `SegmentSpatialState`),
    // then add the station via the client's paired
    // `commit_segment_batch` (routes through
    // `SpatialSim::commit_segment_batch_paired`).
    let dest_seg = SegmentBuilder::new().build_for_world(client.universe(), world_id);
    let dest_seg_id = client
        .world_mut(world_id)
        .unwrap()
        .add_segment(dest_seg)
        .unwrap();
    let mut station_batch = SegmentMutationBatch::new();
    station_batch.add_station(StationSpec {
        config: station_cfg,
        coordinates: coords,
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::default(),
        global_drones: DroneModeConfig::default(),
    });
    client
        .world_mut(world_id)
        .unwrap()
        .commit_segment_batch(dest_seg_id, station_batch)
        .unwrap()
        .unwrap();
    let dest_station = StationRef::new(dest_seg_id, StationId(0));

    let phantom_demander = SegmentId::new(99, 0);
    let request_id = RequestId::from_segment(phantom_demander, 1);
    let phantom_src = StationRef::new(phantom_demander, StationId(0));

    // Build a Push flight ending at the demander. Delivery fires at
    // `dst_arrival_tick` on the demander side. Pick ticks to land
    // right after the first ReceiveTick + empty-tick swap.
    let flight = FlightInfo {
        flight_id: FlightId(0),
        request_id,
        network_id: DroneNetworkId(0),
        src: phantom_src,
        dst: dest_station,
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_X,
        quantity: 5,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: coords,
        dst_pos: coords,
        energy_cost: 0,
        dispatch_tick: 3,
        dst_arrival_tick: 3,
        return_tick: 3,
    };
    let bundle = || DroneSegmentOutputs {
        flights: vec![flight],
        demand_expirations: vec![],
        bounced_redeposits: vec![],
        withdraw_sweeps: vec![],
    };

    // First delivery: tick=2, cursor was 0 → applies. Sample the
    // post-apply state for the after-replay equality check below.
    // Drone outputs ride the paired
    // `ReceiveAddonTick` (emitted immediately before the core
    // `ReceiveTick`); the replay-rejection cursor is
    // `SpatialTick.tick` (same value as `ReceiveTick.tick`).
    let _ = client.process(ClientInput::ReceiveAddonTick {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&SpatialTick::new_drone_only(2, bundle())),
    });
    let _ = client.process(ClientInput::ReceiveTick {
        tick: 2,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });

    // Run a few empty ticks past the original to give the apply
    // queue time to drain whatever events were scheduled.
    for tick in 3..6 {
        let _ = client.process(ClientInput::ReceiveAddonTick {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&SpatialTick::new_drone_only(
                tick,
                DroneSegmentOutputs::default(),
            )),
        });
        let _ = client.process(ClientInput::ReceiveTick {
            tick,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: std::sync::Arc::from([]),
        });
    }

    let item_count_after_first = {
        let arc = client.universe().segment(dest_seg_id).unwrap();
        let seg = arc.lock().unwrap();
        seg.port_state()
            .station_arrays()
            .station_slots(StationId(0))
            .unwrap()
            .item_count(0)
    };

    // Replay-equal-tick: cursor is now 5, so tick=2 is < cursor → dropped.
    // The replay drop is enforced by `apply_drone_outputs` against
    // `SpatialTick.tick`; the paired core `ReceiveTick` carries no
    // drone payload.
    let _ = client.process(ClientInput::ReceiveAddonTick {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&SpatialTick::new_drone_only(2, bundle())),
    });
    let _ = client.process(ClientInput::ReceiveTick {
        tick: 2,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });
    // Replay-older-tick: tick=1 is < cursor → dropped.
    let _ = client.process(ClientInput::ReceiveAddonTick {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&SpatialTick::new_drone_only(1, bundle())),
    });
    let _ = client.process(ClientInput::ReceiveTick {
        tick: 1,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: std::sync::Arc::from([]),
    });
    // Run a couple of empty ticks past the original to give any
    // accidentally-applied bundle time to drain.
    for tick in 6..9 {
        let _ = client.process(ClientInput::ReceiveAddonTick {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&SpatialTick::new_drone_only(
                tick,
                DroneSegmentOutputs::default(),
            )),
        });
        let _ = client.process(ClientInput::ReceiveTick {
            tick,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: std::sync::Arc::from([]),
        });
    }

    let item_count_after_replay = {
        let arc = client.universe().segment(dest_seg_id).unwrap();
        let seg = arc.lock().unwrap();
        seg.port_state()
            .station_arrays()
            .station_slots(StationId(0))
            .unwrap()
            .item_count(0)
    };
    assert_eq!(
        item_count_after_replay, item_count_after_first,
        "replayed bundles (same tick or older) must be dropped by the tick cursor",
    );
}

/// Wire-path keystone — the client's deferred drone-ingest runs
/// POST-mutation through the *real* `NetworkedClient` plumbing.
///
/// The spatial-side invariant test
/// (`factory-drone/tests/drone/station_slot_aba.rs::
/// c1_post_mutation_ingest_reserves_new_on_both_paths`) already proves the
/// server reserves/stamps NEW and that `enqueue_flight_events` ==
/// `enqueue_outputs` when both are *called* post-mutation. But it calls those
/// entry points directly; it never drives the client wire path
/// `ReceiveAddonTick` → stash → `ReceiveTick` → `tick_sim_inner` →
/// `ingest_drone_outputs`. So a misplaced stash consumption (e.g. ingesting
/// *before* the mutation-apply families, or never
/// consuming the stash) would still pass it. This test closes that gap: it
/// drives a real `NetworkedClient` (NOT `ListenHost`, which is the single-
/// authoritative path and never re-ingests drone outputs) through the wire.
///
/// Scenario (slot reuse + flight ingest co-located on client tick 1):
///   1. Set up supplier X at slot 0 (`StationId(0)`, `local_drones = 8`) on
///      `supplier_seg` + demander at slot 0 on `demander_seg` + a drone
///      network. (Initial state is built directly via the paired commit —
///      only the slot-reuse remove/add MUST be wire-scheduled so the apply
///      ordering is real.)
///   2. Wire-schedule TWO `ReceiveSegmentMutationScheduled` at
///      `apply_at_tick = 1`: a `RemoveStation(X)` (`handle 1`) then an
///      `AddStation` (`handle 2`, `local_drones = 8`). They land as two
///      *separate* entries in `scheduled_mutations[1]`, so
///      `apply_scheduled_mutations_impl` replays them as two separate
///      `apply_wire_segment_batch` calls — the remove frees slot 0, the add's
///      freelist pop reuses it (a single batch applies ADDS before REMOVES and
///      would tail-append, NOT reuse). The remove-before-add apply order is
///      guaranteed by the #175 per-tick handle sort (`handle 1 < handle 2`),
///      not by wire-arrival order — the entries would reorder identically even
///      if delivered out of order.
///   3. `ReceiveAddonTick { SpatialTick::new_drone_only(1, bundle) }` —
///      a synthetic Push flight whose `src.local == X` (owner == slot 0) with
///      `dispatch_tick = 2`. `handle_spatial_tick` stashes it on
///      `SimState::pending_drone_ingest` (tick 1 > cursor 0 passes the replay
///      guard); it is NOT ingested yet.
///   4. `ReceiveTick { tick: 1 }` → `tick_sim_inner`: drains the two
///      scheduled mutations (NEW lands at slot 0 with its 8 drones), THEN
///      consumes the stash via `ingest_drone_outputs` →
///      `enqueue_flight_events`, which stamps the flight's `Dispatch`/`Return`
///      scheduler events with the OWNER's CURRENT (post-mutation) station
///      generation, THEN `spatial.tick`.
///   5. Tick to `dispatch_tick`: the `Dispatch` scheduler event fires iff its
///      stamp matches NEW's generation, decrementing NEW's drone reservoir
///      `available 8 → 7` and `in_flight 0 → 1`.
///
/// **The teeth.** After dispatch we assert NEW's reservoir is `available == 7`,
/// `in_flight == 1`. The deferred ingest runs AFTER the remove/add, so the
/// `Dispatch` event is stamped with the live NEW occupant's generation and
/// fires → reservoir decrements. If the ingest regresses to running in
/// `handle_spatial_tick` BEFORE the paired `ReceiveTick`'s mutation apply, it
/// stamps the events with OLD's generation; the station-generation ABA gate in
/// `apply_scheduler_event` then finds `stamp (OLD) != NEW.generation` and
/// SKIPs the `Dispatch`, leaving NEW's reservoir untouched at `available == 8`,
/// `in_flight == 0` — and this assertion FAILS. (The matching `reserved_energy`
/// desync is proven on the server/spatial side by the test
/// cited above and by `c1_pre_mutation_ingest_diverges_reserving_old`; here the
/// drone reservoir is the wire-path-observable witness of the *same* post-vs-
/// pre-mutation stamp, because a freshly wire-added station has zero buffered
/// energy at ingest — there is no point in the wire path to seed it between the
/// mutation apply and the co-located ingest — whereas its drone reservoir is
/// seeded by the `AddStation` spec and is observable immediately. We therefore
/// use `energy_cost = 0` so the energy reservation no-ops and the drone
/// reservoir is the clean signal.)
#[test]
fn c1_client_wire_path_ingest_stamps_new_post_mutation() {
    use factory_client::factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_client::factory_core::utils::TombstonedArrays;
    use factory_client::factory_core::world::StationSpec;
    use factory_client::factory_core::world::mutation::{SegmentMutationBatch, StationIdRef};
    // `SegmentOp` is already imported at module scope from
    // `factory_protocol::mutation` (a re-export of
    // `factory_core::world::SegmentOp`); reuse it for the wire-scheduled
    // remove/add ops.
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_drone_protocol::DroneSegmentOutputs;
    use factory_protocol::ScheduledMutationOrigin;
    use factory_spatial::{DroneModeConfig, GlobalPosition, LocalCoords, WorldCoords};
    use factory_types::{
        FlightId, ItemType, RequestId, StationId, StationRef, StationSlotId, Ticks, TransportMode,
    };

    const ITEM_X: ItemType = 1;
    const DRONES: u16 = 8;

    let mut client = NetworkedClient::new_standalone();
    let world_id = WorldId(0);
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = client.add_drone_network();
    let supplier_coords = GlobalPosition::new(WorldCoords::default(), LocalCoords::new(0, 0));
    let demander_coords = GlobalPosition::new(WorldCoords::default(), LocalCoords::new(100, 0));

    let supplier_supply_slot = || StationSlotConfig::supply(ITEM_X, 100, false);
    let supplier_spec = || StationSpec {
        config: StationConfig::new(vec![supplier_supply_slot()], cfg),
        coordinates: supplier_coords,
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(DRONES),
        global_drones: DroneModeConfig::default(),
    };

    // --- Initial state (direct; commits do not advance the tick) ---------
    // Supplier segment with OLD station X at slot 0 (8 local drones).
    let supplier_seg = SegmentBuilder::new().build_for_world(client.universe(), world_id);
    let supplier_seg = client
        .world_mut(world_id)
        .unwrap()
        .add_segment(supplier_seg)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supplier_spec());
        client
            .world_mut(world_id)
            .unwrap()
            .commit_segment_batch(supplier_seg, batch)
            .unwrap()
            .unwrap();
    }

    // Demander segment with a live station at slot 0 (so the Push flight's
    // `Deposit` target validates in the ingress pre-pass).
    let demander_seg = SegmentBuilder::new().build_for_world(client.universe(), world_id);
    let demander_seg = client
        .world_mut(world_id)
        .unwrap()
        .add_segment(demander_seg)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(StationSpec {
            config: StationConfig::new(vec![StationSlotConfig::demand(ITEM_X, 100)], cfg),
            coordinates: demander_coords,
            network_id: drone_net,
            power_network_id: None,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        });
        client
            .world_mut(world_id)
            .unwrap()
            .commit_segment_batch(demander_seg, batch)
            .unwrap()
            .unwrap();
    }

    // Read OLD's current generation so the wire RemoveStation claims it
    // exactly (a fresh first-add is generation 0, but read it rather than
    // hardcode so the test can't silently rot if the lifecycle changes).
    let old_generation = {
        let seg_arc = client.universe().segment(supplier_seg).unwrap();
        let seg = seg_arc.lock().unwrap();
        seg.port_state()
            .station_arrays()
            .generation(StationId::new(0).idx())
            .expect("OLD station slot 0 must be live")
            .raw()
    };

    // Clocks: standalone starts at tick 0; the first ReceiveTick applies
    // mutations at `apply_tick = current_tick() + 1 = 1`.
    assert_eq!(client.current_tick(), 0, "standalone starts at tick 0");
    let apply_at_tick: Ticks = 1;

    // --- Wire-schedule the slot reuse: remove THEN add, both at tick 1 ----
    // Two separate scheduled entries → two separate apply_wire_segment_batch
    // calls inside the single `apply_scheduled_mutations_impl` drain, so the
    // remove's freed slot 0 is reused by the add (rather than tail-appended
    // as a single batch would do — ADDS run before REMOVES intra-batch).
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id: 1,
            handle: ScheduledMutationHandle(1),
            origin: ScheduledMutationOrigin::Server,
            segment_id: supplier_seg,
            operations: vec![SegmentOp::RemoveStation {
                station: StationIdRef::existing(
                    StationId::new(0),
                    StationGeneration::from_raw(old_generation),
                ),
                cascade: false,
            }],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick,
        },
    ));
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id: 2,
            handle: ScheduledMutationHandle(2),
            origin: ScheduledMutationOrigin::Server,
            segment_id: supplier_seg,
            operations: vec![SegmentOp::AddStation {
                spec: supplier_spec(),
            }],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick,
        },
    ));

    // --- Stash the same-tick flight (owner == slot 0 == X) ---------------
    // Push flight: owner = src = supplier slot 0; `enqueue_flight_events`
    // stamps the Dispatch (dispatch_tick) + Return (return_tick) scheduler
    // events on the owner segment with the owner's CURRENT generation, and
    // reserves `energy_cost` against the owner. We set `energy_cost = 0`
    // because a freshly wire-added station has zero buffered energy at ingest
    // (no seam to seed it between the same-tick mutation apply and the
    // co-located ingest); the drone reservoir — seeded by the AddStation spec
    // and live immediately — is the wire-path-observable witness instead.
    let flight = FlightInfo {
        flight_id: FlightId(0),
        request_id: RequestId::from_segment(supplier_seg, 1),
        network_id: drone_net,
        src: StationRef::new(supplier_seg, StationId::new(0)),
        dst: StationRef::new(demander_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_X,
        quantity: 0,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: supplier_coords,
        dst_pos: demander_coords,
        energy_cost: 0,
        dispatch_tick: apply_at_tick + 1,
        dst_arrival_tick: apply_at_tick + 2,
        return_tick: apply_at_tick + 5,
    };
    let dispatch_tick = flight.dispatch_tick;
    let _ = client.process(ClientInput::ReceiveAddonTick {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&SpatialTick::new_drone_only(
            apply_at_tick,
            DroneSegmentOutputs {
                flights: vec![flight],
                demand_expirations: vec![],
                bounced_redeposits: vec![],
                withdraw_sweeps: vec![],
            },
        )),
    });

    // --- Paired ReceiveTick: drains the remove+add, THEN ingests ----------
    let _ = client.process(ClientInput::ReceiveTick {
        tick: apply_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert_eq!(
        client.current_tick(),
        apply_at_tick,
        "the paired ReceiveTick advances the cursor to the apply tick",
    );

    // --- Vacuity guards: NEW reused slot 0 AND starts with a full reservoir.
    // If the slot were tail-appended instead of reused, NEW would be at a
    // different index and the assertion below would target the wrong row,
    // making the teeth vacuous. The generation bump proves reuse.
    {
        let seg_arc = client.universe().segment(supplier_seg).unwrap();
        let seg = seg_arc.lock().unwrap();
        assert!(
            seg.port_state()
                .station_arrays()
                .is_valid(StationId::new(0)),
            "NEW station must occupy slot 0 after the wire remove+add reuse",
        );
        let new_generation = seg
            .port_state()
            .station_arrays()
            .generation(StationId::new(0).idx())
            .expect("NEW station slot 0 must be live")
            .raw();
        assert_eq!(
            new_generation,
            old_generation.wrapping_add(1),
            "slot 0 reuse must bump the generation (proves remove+add reused the slot, \
             not tail-appended) — otherwise the reservoir assertion is vacuous",
        );
    }
    let pre_dispatch = station_reservoir(&client, supplier_seg, StationId::new(0));
    assert_eq!(
        pre_dispatch,
        (DRONES, 0),
        "NEW reservoir starts full (8 available, 0 in-flight) before dispatch fires",
    );

    // --- Tick to dispatch_tick: the Dispatch event fires (iff stamped NEW).
    // Each `ReceiveTick` is preceded by an empty `ReceiveAddonTick` per the
    // paired protocol (cursor advance; no stash to ingest).
    let mut tick = apply_at_tick + 1;
    while client.current_tick() < dispatch_tick + 1 {
        let _ = client.process(ClientInput::ReceiveAddonTick {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&SpatialTick::new_drone_only(
                tick,
                DroneSegmentOutputs::default(),
            )),
        });
        let _ = client.process(ClientInput::ReceiveTick {
            tick,
            segment_mutations_applied: Arc::from([]),
            world_mutations_applied: Arc::from([]),
            world_checksums: Arc::from([]),
        });
        tick += 1;
    }

    // --- The teeth: NEW's reservoir was decremented by the Dispatch event --
    // The deferred ingest stamped Dispatch with NEW's (post-mutation)
    // generation, so it fired against NEW: available 8 → 7, in_flight 0 → 1.
    // A pre-mutation ingest stamps OLD's generation; the ABA gate in
    // `apply_scheduler_event` skips it (stamp != NEW.generation), leaving NEW
    // untouched at (8, 0).
    let post_dispatch = station_reservoir(&client, supplier_seg, StationId::new(0));
    assert_eq!(
        post_dispatch,
        (DRONES - 1, 1),
        "the client's deferred ingest stamps the flight's Dispatch with the \
         NEW occupant's generation, so dispatch decrements NEW's reservoir \
         (available 8 → 7, in_flight 0 → 1). A pre-mutation ingest stamps OLD's \
         generation; the ABA gate would skip the \
         Dispatch and NEW would stay at (8, 0) — a silent lockstep desync.",
    );
}

/// Reads `(available_drones, in_flight_local_drones)` for a station from the
/// client's mirror `SpatialSim`. Drops the segment-spatial lock before
/// returning so a later assert panic can't poison it.
fn station_reservoir(
    client: &NetworkedClient,
    seg_id: SegmentId,
    station_id: factory_types::StationId,
) -> (u16, u16) {
    let arc = client
        .spatial()
        .segment_spatial(seg_id)
        .expect("segment spatial present");
    let s = arc.lock().expect("spatial lock");
    let idx = s.station_index();
    (
        idx.available_drones(station_id),
        idx.in_flight_drones_for_mode(station_id, factory_types::TransportMode::Local),
    )
}

#[test]
fn receive_world_unsubscribed_drops_world_from_local_universe() {
    // `WorldUnsubscribed` drops the world from the
    // client's local `Universe` (was previously a metadata-only
    // update of `assigned_worlds`). Sibling-world data is left
    // untouched. The mechanism is `SpatialSim::remove_world_cache`
    // (which wraps core's `remove_world_cache` plus the drone-cache
    // scrub) followed by `on_world_removed_inner`.
    use factory_client::factory_core::world::Universe;

    let mut client = NetworkedClient::new();
    let _ = client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![],
        initial_tick: 0,
    });

    // Build a context from a 2-world server universe and ship it
    // through ReceiveUniverseContext so the client has both worlds
    // locally. `assigned_worlds` rides
    // the sibling `SpatialUniverseContext`; feed both halves.
    let mut server = Universe::new_sequential();
    let world_a = server.add_world(factory_spatial::WorldCoords::new(0, 0, 0));
    let world_b = server.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
    let server_spatial = factory_drone::SpatialSim::new();
    let ctx = server.universe_context_snapshot();
    let mut spatial = server_spatial.spatial_universe_context(&server);
    spatial.assigned_worlds = vec![world_a, world_b];

    let _ = client.process(ClientInput::ReceiveAddonUniverseContext {
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&spatial),
    });
    let _ = client.process(ClientInput::ReceiveUniverseContext {
        context: Box::new(ctx),
    });
    assert_eq!(client.universe().world_count(), 2);
    assert_eq!(client.assigned_worlds(), &[world_a, world_b]);

    // Unsubscribe from world B.
    let _ = client.process(ClientInput::ReceiveWorldUnsubscribed(
        factory_protocol::WorldUnsubscribed {
            request_id: factory_types::ClientRequestId(7),
            world_id: world_b,
            reason: factory_protocol::UnsubscribeReason::UserRequested,
        },
    ));

    // World B is gone; world A intact.
    let universe = client.universe();
    assert_eq!(
        universe.world_count(),
        1,
        "world B should be removed from the local universe",
    );
    assert!(
        universe.world(world_a).is_some(),
        "sibling world A must survive an unrelated unsubscribe"
    );
    assert!(
        universe.world(world_b).is_none(),
        "unsubscribed world B should be gone from worlds"
    );
    assert_eq!(
        client.assigned_worlds(),
        &[world_a],
        "assigned_worlds should drop only the unsubscribed entry"
    );
}

#[test]
fn receive_world_unsubscribed_is_idempotent_for_unknown_world() {
    // An Unsubscribed ack for a world the client never
    // tracked must be a quiet no-op. Covers the re-subscribe race
    // and the (impossible-but-defensive) double-unsubscribe case.
    let mut client = NetworkedClient::new();
    let _ = client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![],
        initial_tick: 0,
    });
    let bogus_world = factory_types::WorldId(123);

    let outputs = client.process(ClientInput::ReceiveWorldUnsubscribed(
        factory_protocol::WorldUnsubscribed {
            request_id: factory_types::ClientRequestId(1),
            world_id: bogus_world,
            reason: factory_protocol::UnsubscribeReason::UserRequested,
        },
    ));
    assert!(
        outputs.is_empty(),
        "unsubscribe of an unknown world must not emit any outputs"
    );
    assert!(
        !client.assigned_worlds().contains(&bogus_world),
        "assigned_worlds stays unchanged (bogus was never in it)"
    );
}

#[test]
fn unsubscribe_scrubs_removed_world_supplier_from_surviving_segment_cache() {
    // GH #168: the message-driven world-unsubscribe path must run the
    // `SpatialSim` drone-cache scrub (not just core's
    // `remove_world_cache`), so a removed world's suppliers don't
    // linger in the SURVIVING segments' replicated demand-gen caches
    // until a full resync. Builds two local worlds on a mirror —
    // world A advertises an ITEM_A supplier, world B holds an inert
    // observer segment whose replicated cache picks up that supplier
    // via the per-tick capacity broadcast + scatter (both run on
    // mirrors; only the scheduler is gated off) — then unsubscribes
    // world A and asserts world B's cache drops the now-removed
    // supplier.
    use factory_client::factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_client::factory_core::world::StationSpec;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_spatial::{DroneModeConfig, GlobalPosition, LocalCoords, WorldCoords};
    use factory_types::{ItemType, StationSlotId};

    const ITEM_A: ItemType = 1; // supplied in world A
    const ITEM_C: ItemType = 3; // inert demand in world B (never matched)

    let mut client = NetworkedClient::new();
    let _ = client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![],
        initial_tick: 0,
    });

    // Two local worlds: A (supplier) + B (observer).
    let world_a = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(0, 0, 0));
    let world_b = client
        .host_mut()
        .universe_mut()
        .add_world(WorldCoords::new(1, 0, 0));

    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = client.add_drone_network();

    // World A: a supply station for ITEM_A, slot pre-filled so it
    // advertises non-zero capacity. No power needed — the broadcast
    // advertises item availability, which is item-count-driven.
    let supplier_seg = SegmentBuilder::new().build_for_world(client.universe(), world_a);
    let supplier_seg_id = client
        .world_mut(world_a)
        .unwrap()
        .add_segment(supplier_seg)
        .unwrap();
    let mut supply_batch = SegmentMutationBatch::new();
    let pending = supply_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, false)], cfg),
        coordinates: GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    supply_batch.station_slot_add_items(pending, StationSlotId(0), 100);
    client
        .world_mut(world_a)
        .unwrap()
        .commit_segment_batch(supplier_seg_id, supply_batch)
        .unwrap()
        .unwrap();

    // World B: an inert observer demand station (ITEM_C, never
    // supplied). Its only job is to own a replicated per-segment cache
    // that the scatter populates with world A's ITEM_A supplier.
    let observer_seg = SegmentBuilder::new().build_for_world(client.universe(), world_b);
    let observer_seg_id = client
        .world_mut(world_b)
        .unwrap()
        .add_segment(observer_seg)
        .unwrap();
    let mut demand_batch = SegmentMutationBatch::new();
    demand_batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::demand(ITEM_C, 100)], cfg),
        coordinates: GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    client
        .world_mut(world_b)
        .unwrap()
        .commit_segment_batch(observer_seg_id, demand_batch)
        .unwrap()
        .unwrap();

    let cache_has_a = |c: &NetworkedClient, seg: SegmentId| -> bool {
        c.spatial()
            .with_segment_spatial(seg, |s| {
                // GH #164: per-network sub-caches; single-network fixture ⇒ net 0.
                s.drone_queues()
                    .supplier_cache(factory_types::DroneNetworkId(0))
                    .is_some_and(|cache| cache.has_supplier(ITEM_A, 1))
            })
            .unwrap_or(false)
    };

    // Tick the mirror until world B's observer cache replicates world
    // A's supplier (the periodic capacity broadcast fires within a few
    // dozen ticks).
    let mut cached = false;
    for _ in 0..40 {
        let _ = client.tick_sim();
        if cache_has_a(&client, observer_seg_id) {
            cached = true;
            break;
        }
    }
    assert!(
        cached,
        "precondition: world B's observer cache should replicate world A's ITEM_A supplier",
    );

    // Unsubscribe world A through the message-driven path under test.
    let _ = client.process(ClientInput::ReceiveWorldUnsubscribed(
        factory_protocol::WorldUnsubscribed {
            request_id: factory_types::ClientRequestId(1),
            world_id: world_a,
            reason: factory_protocol::UnsubscribeReason::UserRequested,
        },
    ));

    // The #168 fix: world A's supplier must be scrubbed from world B's
    // SURVIVING segment cache immediately — without waiting for a full
    // resync. With the pre-fix wiring (core-only `remove_world_cache`)
    // this assert fails: the ghost supplier lingers. Use `.expect()`
    // (not the loop's `unwrap_or(false)`) so the test also fails if the
    // scrub wrongly dropped world B's whole spatial-state entry instead
    // of just the stale supplier.
    let observer_still_has_a = client
        .spatial()
        .with_segment_spatial(observer_seg_id, |s| {
            // GH #164: per-network sub-caches; single-network fixture ⇒ net 0.
            s.drone_queues()
                .supplier_cache(factory_types::DroneNetworkId(0))
                .is_some_and(|cache| cache.has_supplier(ITEM_A, 1))
        })
        .expect("world B's observer spatial state must survive world A's removal");
    assert!(
        !observer_still_has_a,
        "world A's supplier must be scrubbed from world B's surviving cache on unsubscribe",
    );
    // Sanity: the surviving world stayed; the removed world is gone.
    assert!(
        client.universe().world(world_b).is_some(),
        "sibling world B must survive",
    );
    assert!(
        client.universe().world(world_a).is_none(),
        "unsubscribed world A should be gone from the local universe",
    );
}

#[test]
fn unsubscribe_on_standalone_client_cascades_before_scrub_without_panicking() {
    // GH #168 (codex follow-up): the unsubscribe path is public via
    // `process`, so a self-authoritative (non-mirror) client can reach
    // it. Such a client schedules locally (server-mode `SpatialSim`), so
    // its drone-network cache holds the advertised supplier — and
    // `SpatialSim::remove_world_cache` debug-asserts `scrubbed == 0`
    // for non-mirrors (the station cascade must clear the network
    // entries first). `handle_world_unsubscribed_inner` runs that
    // cascade before the scrub for non-mirrors, exactly as the
    // `UniverseOp::RemoveWorld` apply path does; without it this test
    // panics on the assert.
    use factory_client::factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_client::factory_core::world::StationSpec;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_spatial::{DroneModeConfig, GlobalPosition, LocalCoords, WorldCoords};
    use factory_types::{ItemType, StationSlotId};

    const ITEM_A: ItemType = 1;

    let mut client = NetworkedClient::new_standalone();
    let world = client.assigned_worlds()[0];
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let drone_net = client.add_drone_network();

    // A supply station that advertises ITEM_A. With no demander the
    // local scheduler ingests the capacity into its network supplier
    // cache but schedules no flight — leaving a stable cross-tick cache
    // entry that the wholesale-removal scrub would otherwise find.
    let seg = SegmentBuilder::new().build_for_world(client.universe(), world);
    let seg_id = client.world_mut(world).unwrap().add_segment(seg).unwrap();
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, false)], cfg),
        coordinates: GlobalPosition::new(WorldCoords::default(), LocalCoords::new(0, 0)),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    batch.station_slot_add_items(pending, StationSlotId(0), 100);
    client
        .world_mut(world)
        .unwrap()
        .commit_segment_batch(seg_id, batch)
        .unwrap()
        .unwrap();

    // Let the supplier advertise and the local scheduler ingest it.
    for _ in 0..30 {
        let _ = client.tick_sim();
    }

    // The path under test: must not panic on the non-mirror scrub assert.
    let _ = client.process(ClientInput::ReceiveWorldUnsubscribed(
        factory_protocol::WorldUnsubscribed {
            request_id: factory_types::ClientRequestId(1),
            world_id: world,
            reason: factory_protocol::UnsubscribeReason::UserRequested,
        },
    ));
    assert!(
        client.universe().world(world).is_none(),
        "the unsubscribed world should be removed on a standalone client",
    );
}

// =============================================================================
// Render-side state projection (#176 Phase 1 — storage domain).
//
// `RenderView::projected_storage` folds the local client's in-flight overlay
// ops (the 6 storage item ops + the 2 config ops) over the authoritative
// cache and surfaces the **new** `ObservedStorageState` for the renderer,
// while `RenderView::storage_cache` still gives the **old** state side by
// side. Replay-on-read: the fold runs each call against the current cache.
// The projection is render-only — it never feeds the sim or the lockstep
// `state_hash`.
// =============================================================================

/// Build a one-segment client whose storage 0 is observed (synced into the
/// render cache) and whose slot-limit config is registered on the universe
/// so the projection's per-item-type limit lookups resolve.
///
/// `fill = Some((item, qty))` preloads one stack (capacity 1000); `None`
/// leaves an empty storage of `capacity`. Returns
/// `(client, segment_id, storage_id, config_id)`.
fn setup_storage_projection_client(
    fill: Option<(factory_types::ItemType, u16)>,
    capacity: u32,
) -> (
    NetworkedClient,
    SegmentId,
    factory_types::StorageId,
    SlotLimitConfigId,
) {
    use factory_client::factory_core::utils::builders::SegmentBuilder;

    let mut client = NetworkedClient::new();
    let segment_id = SegmentId::new(0, 0);
    let world_id = WorldId(0);
    client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![world_id],
        initial_tick: 0,
    });
    // Register the storage's config on the universe; the projection's
    // `registry.get(config_id)` (reached on every fold replay) panics on
    // an unregistered id, so a real id is required — not the NONE sentinel.
    let cfg = client
        .host_mut()
        .universe_mut()
        .add_slot_limit_config(SlotLimitConfig::new(u16::MAX));
    // Build against the *client universe's* registry so `cfg` validates
    // at commit time (the default `build()` uses a throwaway registry
    // that only knows the seeded unlimited config).
    let segment = {
        let registry = client.universe().slot_limit_registry();
        match fill {
            Some((item, qty)) => SegmentBuilder::new()
                .storage_with_items(cfg, item, qty)
                .build_with_registry(registry),
            None => SegmentBuilder::new()
                .storage(capacity, cfg)
                .build_with_registry(registry),
        }
    };
    client
        .host_mut()
        .universe_mut()
        .insert_segment(world_id, segment_id, segment)
        .unwrap();
    let storage_id = factory_types::StorageId::new(0);
    client
        .observation_mut(world_id)
        .unwrap()
        .set_observed_storages(segment_id, &[storage_id]);
    (client, segment_id, storage_id, cfg)
}

/// `StorageIdRef::External` for `id` at the zero generation (the overlay
/// submit path ignores the generation — it resolves to the id alone).
fn ext_storage(id: factory_types::StorageId) -> factory_client::factory_core::world::StorageIdRef {
    factory_client::factory_core::world::StorageIdRef::External {
        id,
        generation: factory_types::StorageGeneration::ZERO,
    }
}

#[test]
fn projected_storage_reflects_in_flight_pull() {
    // The container gap: a pull must update the displayed slots AND the
    // cursor instantly, or it reads as a dropped input. The projection
    // surfaces the post-pull state; the authoritative cache still holds
    // the pre-pull state (old + new exposed side by side).
    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 100)), 0);
    let world_id = WorldId(0);

    // Submit a pull that drains the only occupied slot.
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::StoragePull {
                storage: ext_storage(storage_id),
                max_stacks: 1,
                stack_size: 200,
            }],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();

    // Authoritative (old) — unchanged by the in-flight pull.
    let cached = view
        .storage_cache(segment_id)
        .unwrap()
        .get(storage_id)
        .unwrap();
    assert_eq!(cached.occupied_count(), 1, "old state retains the stack");
    assert_eq!(cached.info().total_item_count, 100);
    assert_eq!(cached.next_drain(), Some(0), "old cursor points at slot 0");

    // Projected (new) — the pull drained slot 0; counts AND cursor move.
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(projected.occupied_count, 0, "projection shows the drain");
    assert_eq!(projected.total_item_count, 0);
    assert!(projected.slots[0].is_none(), "projected slot 0 emptied");
    assert_eq!(projected.next_drain, None, "projected cursor cleared");
}

#[test]
fn projected_storage_composes_chained_pulls() {
    // Replay-on-read: the fold runs over EVERY in-flight op on the domain
    // each read, so two separate-submission pulls compose — the second
    // sees the first's post-pull state (100 → 70 → 40).
    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 100)), 0);
    let world_id = WorldId(0);

    for _ in 0..2 {
        client
            .world_mut(world_id)
            .unwrap()
            .mutations()
            .request_segment(
                segment_id,
                vec![SegmentOp::StoragePull {
                    storage: ext_storage(storage_id),
                    max_stacks: 1,
                    stack_size: 30,
                }],
            )
            .unwrap();
    }

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(
        projected.total_item_count, 40,
        "two 30-item pulls compose against the post-first-pull state",
    );
}

#[test]
fn projected_storage_reflects_set_storage_mode() {
    // Config-class op: `SetStorageMode` has no OpResult, but the fold
    // replays it so the projection shows the new mode. Old state (cache)
    // keeps the default FIFO.
    use factory_client::factory_core::logistics::StorageMode;

    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 50)), 0);
    let world_id = WorldId(0);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetStorageMode {
                storage: ext_storage(storage_id),
                mode: StorageMode::Lifo,
            }],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    assert_eq!(
        view.storage_cache(segment_id)
            .unwrap()
            .get(storage_id)
            .unwrap()
            .mode(),
        StorageMode::Fifo,
        "authoritative cache keeps the old mode",
    );
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(
        projected.mode,
        StorageMode::Lifo,
        "projection shows new mode"
    );
    // The config op touches no contents.
    assert_eq!(projected.total_item_count, 50);
}

#[test]
fn projected_storage_composes_slot_limit_with_push() {
    // Composition soundness across a same-batch config + value op: the
    // fold owns the NEW state, so a `StoragePushStacks` in the same batch
    // as a `SetStorageSlotLimitConfigId` sees the new (smaller) per-slot
    // limit. With the default unlimited config the 100-item push would
    // land in one slot; composed against the 50-cap config it splits
    // across two slots.
    use factory_client::factory_core::logistics::Stack;

    let (mut client, segment_id, storage_id, _cfg_big) = setup_storage_projection_client(None, 10);
    let world_id = WorldId(0);
    let cfg_small = client
        .host_mut()
        .universe_mut()
        .add_slot_limit_config(SlotLimitConfig::new(50));

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::SetStorageSlotLimitConfigId {
                    storage: ext_storage(storage_id),
                    config_id: cfg_small,
                },
                SegmentOp::StoragePushStacks {
                    storage: ext_storage(storage_id),
                    stacks: vec![Stack::new(7, 100)],
                },
            ],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(
        projected.slot_limit_config_id, cfg_small,
        "projection reflects the in-flight config change",
    );
    assert_eq!(
        projected.occupied_count, 2,
        "the push composed against the new 50-cap config (split across two slots)",
    );
    assert_eq!(
        projected.slots[0],
        Some(Stack::new(7, 50)),
        "first slot capped at the composed limit",
    );
    assert_eq!(projected.total_item_count, 100);
}

#[test]
fn projected_storage_unregistered_slot_limit_config_id_does_not_panic() {
    // A client-submitted `SetStorageSlotLimitConfigId` carrying an
    // *unregistered* config id must not panic the overlay fold. The fold's
    // per-replay `registry.get` panics on an unregistered id, so the
    // submit-time prediction of a same-batch value op (which replays the
    // config change) would crash without the guard. Core rejects the op
    // (`InvalidSlotLimitConfigId`) and leaves the old config in force; the
    // projection composes the same way — the bogus id is ignored.
    use factory_client::factory_core::logistics::Stack;
    use factory_client::overlay::OpPrediction;

    let (mut client, segment_id, storage_id, cfg) =
        setup_storage_projection_client(Some((7, 100)), 0);
    let world_id = WorldId(0);
    let unregistered = SlotLimitConfigId(9999);

    // Same batch: a config change to a bogus id, then a value op on the
    // same storage. The value op's prediction replays the config op —
    // the panic site pre-fix. Submit must not panic.
    let ack = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::SetStorageSlotLimitConfigId {
                    storage: ext_storage(storage_id),
                    config_id: unregistered,
                },
                SegmentOp::StoragePushStacks {
                    storage: ext_storage(storage_id),
                    stacks: vec![Stack::new(7, 50)],
                },
            ],
        )
        .expect("submit must not panic on an unregistered config id");
    assert!(
        matches!(ack.predictions[1], Some(OpPrediction::StoragePushStacks(_))),
        "the push prediction composed against the old config (bogus id ignored)",
    );

    // A render read of the projection must not panic either, and the old
    // (registered) config still stands.
    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(
        projected.slot_limit_config_id, cfg,
        "unregistered config change is a no-op — old config in force",
    );
}

#[test]
fn projected_storage_miss_path_returns_cached() {
    // No in-flight op on the storage → the projection is the cache entry
    // verbatim (the O(1) zero-copy borrow path). And an unobserved
    // storage projects to `None`.
    let (client, segment_id, storage_id, _cfg) = setup_storage_projection_client(Some((7, 100)), 0);

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let cached = view
        .storage_cache(segment_id)
        .unwrap()
        .get(storage_id)
        .unwrap()
        .info();
    let projected = view
        .projected_storage(segment_id, storage_id, registry)
        .expect("storage observed");
    assert_eq!(
        &*projected, cached,
        "miss path returns the authoritative state unchanged",
    );

    // Unobserved storage → no cache entry → no projection.
    assert!(
        view.projected_storage(segment_id, factory_types::StorageId::new(99), registry)
            .is_none(),
        "unobserved storage projects to None",
    );
}

#[test]
fn projection_does_not_affect_state_hash() {
    // Determinism contract: submitting overlay ops (which feed the
    // projection) and reading the projection must not perturb the sim's
    // `state_hash`. Server and remote clients see no projection, so the
    // lockstep cross-check must hold.
    use factory_client::factory_core::logistics::StorageMode;

    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 100)), 0);
    let world_id = WorldId(0);

    let hash_before = client.universe().world_state_hash(world_id);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::StoragePull {
                    storage: ext_storage(storage_id),
                    max_stacks: 1,
                    stack_size: 40,
                },
                SegmentOp::SetStorageMode {
                    storage: ext_storage(storage_id),
                    mode: StorageMode::Lifo,
                },
            ],
        )
        .unwrap();

    // Exercise the read path too.
    {
        let registry = client.universe().slot_limit_registry();
        let view = client.render_view();
        let _ = view.projected_storage(segment_id, storage_id, registry);
    }

    let hash_after = client.universe().world_state_hash(world_id);
    assert_eq!(
        hash_before, hash_after,
        "render-side projection must not influence the sim state_hash",
    );
}

#[test]
fn config_op_applied_cleanly_drops_overlay_silently() {
    // No-OpResult config reconcile class: a config op that applies cleanly
    // (not in `operation_failures`) ends its overlay lifecycle silently —
    // no PendingResultMismatch (nothing to compare) and no
    // PendingOpFailedAtApply. The local sim now shows the config; the
    // projection's miss path serves the authoritative state.
    use factory_client::factory_core::logistics::StorageMode;

    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 50)), 0);
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetStorageMode {
                storage: ext_storage(storage_id),
                mode: StorageMode::Lifo,
            }],
        )
        .unwrap()
        .request_id;
    assert_eq!(client.services().overlay().pending_count(), 1);

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 21);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![SegmentOp::SetStorageMode {
            storage: ext_storage(storage_id),
            mode: StorageMode::Lifo,
        }],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![None],
    };
    let outputs = client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });

    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            ClientOutput::PendingResultMismatch { .. }
                | ClientOutput::PendingOpFailedAtApply { .. }
        )),
        "a cleanly-applied config op emits no per-op overlay event",
    );
    assert_eq!(
        client.services().overlay().pending_count(),
        0,
        "config overlay entry dropped on apply",
    );
}

#[test]
fn config_op_reconfig_rejected_snaps_back() {
    // #174 reconfig-rejected: a config op that fails at apply
    // (`operation_failures`) snaps back via PendingOpFailedAtApply so the
    // embedder reverts the eager display.
    use factory_client::factory_core::logistics::StorageMode;

    let (mut client, segment_id, storage_id, _cfg) =
        setup_storage_projection_client(Some((7, 50)), 0);
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetStorageMode {
                storage: ext_storage(storage_id),
                mode: StorageMode::Lifo,
            }],
        )
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 22);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![SegmentOp::SetStorageMode {
            storage: ext_storage(storage_id),
            mode: StorageMode::Lifo,
        }],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![(
            0,
            factory_protocol::mutation::OperationFailureInfo {
                reason: "reconfig_rejected".to_string(),
                is_dependency_failure: false,
            },
        )],
        op_results: vec![None],
    };
    let outputs = client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });

    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::PendingOpFailedAtApply { request_id: r, op_index: 0, .. } if *r == request_id
        )),
        "a rejected config op snaps back via PendingOpFailedAtApply",
    );
    assert_eq!(
        client.services().overlay().pending_count(),
        0,
        "config overlay entry dropped on failed apply",
    );
}

// =============================================================================
// Render-side state projection (#176 Phase 1 — factory buffer domain).
//
// `RenderView::projected_factory_buffer` folds the `Factory(FactoryId)`
// domain's in-flight overlay ops over the cached `FactoryBufferInfo`: per-port
// push/pull value ops compose with the whole-factory config ops
// (SetFactoryRecipe / SetFactoryRecipeWithBuffers / ResizeFactoryBuffers /
// ClearFactoryRecipe) that reshape the buffers (counts, filters, displaced
// contents). The fold mirrors core's buffer methods on temp buffers, so it
// can't drift from sim apply; the projection is render-only.
// =============================================================================

/// Build a one-segment client with one observed processor factory (input +
/// output buffers + a recipe). Returns `(client, segment_id, factory_id,
/// config_id)`. The factory's buffer config is registered on the universe so
/// the projection's per-item-type limit lookups resolve.
fn setup_factory_projection_client(
    inputs: Vec<(factory_types::ItemType, u16)>,
    outputs: Vec<(factory_types::ItemType, u16)>,
    cycle_ticks: u16,
) -> (
    NetworkedClient,
    SegmentId,
    factory_types::FactoryId,
    SlotLimitConfigId,
) {
    use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let mut client = NetworkedClient::new();
    let segment_id = SegmentId::new(0, 0);
    let world_id = WorldId(0);
    client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![world_id],
        initial_tick: 0,
    });
    let cfg = client
        .host_mut()
        .universe_mut()
        .add_slot_limit_config(SlotLimitConfig::new(u16::MAX));
    let segment = {
        let registry = client.universe().slot_limit_registry();
        SegmentBuilder::new()
            .factory(
                FactoryBuilder::processor(inputs, outputs, cycle_ticks).with_slot_limit_config(cfg),
            )
            .build_with_registry(registry)
    };
    client
        .host_mut()
        .universe_mut()
        .insert_segment(world_id, segment_id, segment)
        .unwrap();
    let factory_id = factory_types::FactoryId::new(0);
    client
        .observation_mut(world_id)
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);
    (client, segment_id, factory_id, cfg)
}

/// `FactoryIdRef::External` for `id` at the zero generation.
fn ext_factory(id: factory_types::FactoryId) -> factory_client::factory_core::world::FactoryIdRef {
    factory_client::factory_core::world::FactoryIdRef::External {
        id,
        generation: FactoryGeneration::ZERO,
    }
}

fn item_batch(item_type: factory_types::ItemType, quantity: u16) -> factory_types::ItemBatch {
    factory_types::ItemBatch {
        item_type,
        quantity,
    }
}

#[test]
fn projected_factory_buffer_reflects_in_flight_push() {
    use factory_client::factory_core::logistics::Stack;
    use factory_client::factory_core::logistics::buffer::BufferFilter;
    use factory_client::factory_core::production::FactoryBufferPort;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::FactoryBufferPush {
                factory: ext_factory(factory_id),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(1, 5),
            }],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();

    // Sanity: the processor's recipe gave input 0 a Typed(1) filter.
    let cached = view
        .factory_buffer_state_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap();
    assert_eq!(cached.inputs()[0].filter, BufferFilter::Typed(1));
    assert_eq!(cached.inputs()[0].item_count, 0, "old state: empty input");

    // Projected: the push landed 5 items of type 1 in input 0.
    let projected = view
        .projected_factory_buffer(segment_id, factory_id, registry)
        .expect("factory observed");
    assert_eq!(
        projected.inputs[0].item_count, 5,
        "projection shows the push"
    );
    assert_eq!(projected.inputs[0].current_item_type, Some(1));
}

#[test]
fn projected_factory_buffer_recipe_change_displaces_and_refilters() {
    // Composition: a same-batch push then a recipe change to a different
    // input type. The fold owns the new state, so the recipe's Typed(7)
    // filter displaces the just-pushed type-1 items (count -> 0) and the
    // projected filter is the new one.
    use factory_client::factory_core::logistics::Stack;
    use factory_client::factory_core::logistics::buffer::BufferFilter;
    use factory_client::factory_core::production::{FactoryBufferPort, Recipe};

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::FactoryBufferPush {
                    factory: ext_factory(factory_id),
                    port: FactoryBufferPort::Input(0),
                    stack: Stack::new(1, 5),
                },
                SegmentOp::SetFactoryRecipe {
                    factory: ext_factory(factory_id),
                    recipe: Recipe::new(vec![item_batch(7, 1)], vec![item_batch(8, 1)]),
                    ticks_per_cycle: 4,
                },
            ],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_factory_buffer(segment_id, factory_id, registry)
        .expect("factory observed");
    assert_eq!(
        projected.inputs[0].filter,
        BufferFilter::Typed(7),
        "projected input filter is the new recipe's type",
    );
    assert_eq!(
        projected.inputs[0].item_count, 0,
        "type-1 items displaced by the recipe change",
    );
    assert_eq!(projected.outputs[0].filter, BufferFilter::Typed(8));
}

#[test]
fn projected_factory_buffer_push_to_removed_port_composes_soundly() {
    // A same-batch push to a port a recipe REMOVES must see the port gone
    // (accept nothing) — no silent None that hides the conflict.
    use factory_client::factory_core::logistics::Stack;
    use factory_client::factory_core::production::{FactoryBufferPort, Recipe};
    use factory_client::overlay::OpPrediction;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    // SetFactoryRecipeWithBuffers to (1 input, 0 outputs) resizes the output
    // ports away; the same-batch push to Output(0) then accepts nothing.
    let ack = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::SetFactoryRecipeWithBuffers {
                    factory: ext_factory(factory_id),
                    recipe: Recipe::new(vec![item_batch(1, 1)], vec![]),
                    ticks_per_cycle: 4,
                },
                SegmentOp::FactoryBufferPush {
                    factory: ext_factory(factory_id),
                    port: FactoryBufferPort::Output(0),
                    stack: Stack::new(2, 9),
                },
            ],
        )
        .unwrap();

    assert_eq!(
        ack.predictions[1],
        Some(OpPrediction::FactoryBufferPush(9)),
        "push to the removed output port accepts nothing (full leftover)",
    );

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_factory_buffer(segment_id, factory_id, registry)
        .expect("factory observed");
    assert!(
        projected.outputs.is_empty(),
        "the recipe removed the output port from the projection",
    );
    assert_eq!(projected.inputs.len(), 1);
}

#[test]
fn projected_factory_buffer_miss_path_returns_cached() {
    let (client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let cached = view
        .factory_buffer_state_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .info();
    let projected = view
        .projected_factory_buffer(segment_id, factory_id, registry)
        .expect("factory observed");
    assert_eq!(
        &*projected, cached,
        "miss path returns the authoritative state"
    );

    assert!(
        view.projected_factory_buffer(segment_id, factory_types::FactoryId::new(99), registry)
            .is_none(),
        "unobserved factory projects to None",
    );
}

#[test]
fn projection_does_not_affect_state_hash_factory() {
    use factory_client::factory_core::logistics::Stack;
    use factory_client::factory_core::production::{FactoryBufferPort, Recipe};

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    let hash_before = client.universe().world_state_hash(world_id);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::FactoryBufferPush {
                    factory: ext_factory(factory_id),
                    port: FactoryBufferPort::Input(0),
                    stack: Stack::new(1, 5),
                },
                SegmentOp::SetFactoryRecipe {
                    factory: ext_factory(factory_id),
                    recipe: Recipe::new(vec![item_batch(7, 1)], vec![item_batch(8, 1)]),
                    ticks_per_cycle: 4,
                },
            ],
        )
        .unwrap();
    {
        let registry = client.universe().slot_limit_registry();
        let view = client.render_view();
        let _ = view.projected_factory_buffer(segment_id, factory_id, registry);
    }

    assert_eq!(
        hash_before,
        client.universe().world_state_hash(world_id),
        "factory projection must not influence the sim state_hash",
    );
}

#[test]
fn factory_config_op_reconfig_rejected_snaps_back() {
    // The shared no-OpResult config reconcile class covers factory recipe
    // ops too: a rejected SetFactoryRecipe snaps back via
    // PendingOpFailedAtApply.
    use factory_client::factory_core::production::Recipe;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    let recipe = Recipe::new(vec![item_batch(7, 1)], vec![item_batch(8, 1)]);
    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetFactoryRecipe {
                factory: ext_factory(factory_id),
                recipe: recipe.clone(),
                ticks_per_cycle: 4,
            }],
        )
        .unwrap()
        .request_id;
    assert_eq!(client.services().overlay().pending_count(), 1);

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 31);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![SegmentOp::SetFactoryRecipe {
            factory: ext_factory(factory_id),
            recipe,
            ticks_per_cycle: 4,
        }],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![(
            0,
            factory_protocol::mutation::OperationFailureInfo {
                reason: "reconfig_rejected".to_string(),
                is_dependency_failure: false,
            },
        )],
        op_results: vec![None],
    };
    let outputs = client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });

    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::PendingOpFailedAtApply { request_id: r, op_index: 0, .. } if *r == request_id
        )),
        "a rejected factory config op snaps back via PendingOpFailedAtApply",
    );
    assert_eq!(client.services().overlay().pending_count(), 0);
}

#[test]
fn projected_factory_surfaces_pending_recipe_identity() {
    // The unified query surfaces the in-flight recipe identity (captured
    // from the overlay) + the projected ticks_per_cycle alongside the
    // projected buffers — recipe identity is core-tier, not folded into
    // the buffer cache.
    use factory_client::factory_core::production::Recipe;
    use factory_client::overlay::PendingRecipeChange;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    let new_recipe = Recipe::new(vec![item_batch(7, 1)], vec![item_batch(8, 1)]);
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetFactoryRecipe {
                factory: ext_factory(factory_id),
                recipe: new_recipe.clone(),
                ticks_per_cycle: 7,
            }],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_factory(segment_id, factory_id, registry)
        .expect("factory observed");
    match projected.pending_recipe {
        Some(PendingRecipeChange::Set(r)) => assert_eq!(*r, new_recipe),
        other => panic!("expected Set(recipe), got {other:?}"),
    }
    assert_eq!(
        projected.ticks_per_cycle, 7,
        "projected cycle length is the in-flight op's value",
    );
    // The buffer half reflects the recipe's new filters too.
    assert_eq!(
        projected.buffers.inputs[0].filter,
        factory_client::factory_core::logistics::buffer::BufferFilter::Typed(7),
    );
}

#[test]
fn projected_factory_clear_recipe_and_latest_wins() {
    // ClearFactoryRecipe projects PendingRecipeChange::Clear and
    // ticks_per_cycle = 1 (core placeholder). A later recipe op supersedes
    // an earlier one (matches apply order).
    use factory_client::factory_core::production::Recipe;
    use factory_client::overlay::PendingRecipeChange;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    // Clear in flight.
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::ClearFactoryRecipe {
                factory: ext_factory(factory_id),
            }],
        )
        .unwrap();
    {
        let registry = client.universe().slot_limit_registry();
        let view = client.render_view();
        let projected = view
            .projected_factory(segment_id, factory_id, registry)
            .unwrap();
        assert_eq!(projected.pending_recipe, Some(PendingRecipeChange::Clear));
        assert_eq!(projected.ticks_per_cycle, 1);
    }

    // A later SetFactoryRecipe supersedes the clear.
    let recipe_b = Recipe::new(vec![item_batch(9, 1)], vec![item_batch(8, 1)]);
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetFactoryRecipe {
                factory: ext_factory(factory_id),
                recipe: recipe_b.clone(),
                ticks_per_cycle: 9,
            }],
        )
        .unwrap();
    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_factory(segment_id, factory_id, registry)
        .unwrap();
    match projected.pending_recipe {
        Some(PendingRecipeChange::Set(r)) => assert_eq!(*r, recipe_b),
        other => panic!("latest recipe op should win, got {other:?}"),
    }
    assert_eq!(projected.ticks_per_cycle, 9);
}

#[test]
fn projected_factory_no_inflight_recipe_uses_base() {
    // No recipe op in flight (only a value push) → no pending recipe
    // change, and ticks_per_cycle is the cached base.
    use factory_client::factory_core::logistics::Stack;
    use factory_client::factory_core::production::FactoryBufferPort;

    let (mut client, segment_id, factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::FactoryBufferPush {
                factory: ext_factory(factory_id),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(1, 5),
            }],
        )
        .unwrap();

    let registry = client.universe().slot_limit_registry();
    let view = client.render_view();
    let projected = view
        .projected_factory(segment_id, factory_id, registry)
        .unwrap();
    assert!(
        projected.pending_recipe.is_none(),
        "no recipe op in flight → authoritative recipe stands",
    );
    assert_eq!(
        projected.ticks_per_cycle, 4,
        "ticks_per_cycle falls back to the cached base (cycle 4)",
    );
    // The value push still shows in the unified query's buffer half.
    assert_eq!(projected.buffers.inputs[0].item_count, 5);
}

// =============================================================================
// Render-side state projection (#176 Phase 1 — station domain).
//
// `RenderView::projected_station` folds the `Station(StationId)` domain's
// in-flight overlay ops over the cached `StationInfo`: per-slot add/remove
// value ops compose with the whole-station config ops (SetStationSlotItemType /
// Mode / LimitConfigId). Render-only.
// =============================================================================

/// Build a one-segment client with one observed supply station (one slot of
/// item type 1, capacity 1000) optionally preloaded with `initial_items`.
/// Returns `(client, segment_id, station_id, config_id)`.
fn setup_station_projection_client(
    initial_items: u16,
) -> (
    NetworkedClient,
    SegmentId,
    factory_types::StationId,
    SlotLimitConfigId,
) {
    use factory_client::factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_client::factory_core::utils::builders::SegmentBuilder;
    use factory_client::factory_core::world::StationSpec;
    use factory_client::factory_core::world::mutation::SegmentMutationBatch;
    use factory_spatial::{DroneModeConfig, GlobalPosition};

    let mut client = NetworkedClient::new();
    let world_id = WorldId(0);
    client.process(ClientInput::ReceiveWelcome {
        assigned_worlds: vec![world_id],
        initial_tick: 0,
    });
    let cfg = client.add_slot_limit_config(SlotLimitConfig::new(u16::MAX));
    let drone_net = client.add_drone_network();
    // Stations carry spatial state, so the segment must be attached through
    // the client (seeds the paired SegmentSpatialState) and the station added
    // via the paired commit_segment_batch (a bare insert + commit panics
    // under sanity-check).
    let dest_seg = SegmentBuilder::new().build_for_world(client.universe(), world_id);
    let segment_id = client
        .world_mut(world_id)
        .unwrap()
        .add_segment(dest_seg)
        .unwrap();
    let mut batch = SegmentMutationBatch::new();
    batch.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(1, 1000, false)], cfg)
            .with_energy_buffer_capacity(1000),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: drone_net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(2),
        global_drones: DroneModeConfig::default(),
    });
    client
        .world_mut(world_id)
        .unwrap()
        .commit_segment_batch(segment_id, batch)
        .unwrap()
        .unwrap();

    let station_id = factory_types::StationId::new(0);
    if initial_items > 0 {
        let mut batch = SegmentMutationBatch::new();
        batch.station_slot_add_items(station_id, factory_types::StationSlotId(0), initial_items);
        client
            .world_mut(world_id)
            .unwrap()
            .commit_segment_batch(segment_id, batch)
            .unwrap()
            .unwrap();
    }
    client
        .observation_mut(world_id)
        .unwrap()
        .observe_station(segment_id, station_id);
    (client, segment_id, station_id, cfg)
}

/// `StationIdRef` for `id` at the zero generation.
fn ext_station(id: factory_types::StationId) -> factory_client::factory_core::world::StationIdRef {
    factory_client::factory_core::world::StationIdRef::existing(id, StationGeneration::ZERO)
}

#[test]
fn projected_station_reflects_add_and_remove() {
    let (mut client, segment_id, station_id, _cfg) = setup_station_projection_client(100);
    let world_id = WorldId(0);
    let slot = factory_types::StationSlotId(0);

    // Compose an add then a remove: 100 + 20 - 50 = 70.
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::StationSlotAddItems {
                    station: ext_station(station_id),
                    slot,
                    quantity: 20,
                },
                SegmentOp::StationSlotRemoveItems {
                    station: ext_station(station_id),
                    slot,
                    quantity: 50,
                },
            ],
        )
        .unwrap();

    let view = client.render_view();
    assert_eq!(
        view.station_cache(segment_id)
            .unwrap()
            .get(station_id)
            .unwrap()
            .slots()[0]
            .item_count,
        100,
        "authoritative cache keeps the old count",
    );
    let projected = view
        .projected_station(segment_id, station_id)
        .expect("station observed");
    assert_eq!(
        projected.slots[0].item_count, 70,
        "add then remove compose in the projection",
    );
}

#[test]
fn projected_station_reflects_config_ops() {
    use factory_client::factory_core::drone::SlotMode;

    let (mut client, segment_id, station_id, cfg) = setup_station_projection_client(0);
    let world_id = WorldId(0);
    let slot = factory_types::StationSlotId(0);
    // A second slot-limit config to retype the station to.
    let cfg2 = client.add_slot_limit_config(SlotLimitConfig::new(50));

    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::SetStationSlotItemType {
                    station: ext_station(station_id),
                    slot,
                    item_type: Some(9),
                },
                SegmentOp::SetStationSlotMode {
                    station: ext_station(station_id),
                    slot,
                    mode: SlotMode::Demand,
                },
                SegmentOp::SetStationSlotLimitConfigId {
                    station: ext_station(station_id),
                    config_id: cfg2,
                },
            ],
        )
        .unwrap();

    let view = client.render_view();
    // Authoritative: original supply config, item type 1, cfg.
    let cached = view
        .station_cache(segment_id)
        .unwrap()
        .get(station_id)
        .unwrap();
    assert_eq!(cached.slots()[0].config.item_type, Some(1));
    assert_eq!(cached.config().slot_limit_config_id, cfg);

    let projected = view
        .projected_station(segment_id, station_id)
        .expect("station observed");
    assert_eq!(
        projected.slots[0].config.item_type,
        Some(9),
        "projected slot item type reflects the in-flight config op",
    );
    assert_eq!(projected.slots[0].config.mode, SlotMode::Demand);
    assert_eq!(
        projected.config.slot_limit_config_id, cfg2,
        "projected station slot-limit config reflects the in-flight op",
    );
}

#[test]
fn projected_station_miss_path_and_unobserved() {
    let (client, segment_id, station_id, _cfg) = setup_station_projection_client(40);

    let view = client.render_view();
    let cached = view
        .station_cache(segment_id)
        .unwrap()
        .get(station_id)
        .unwrap();
    let projected = view
        .projected_station(segment_id, station_id)
        .expect("station observed");
    // Miss path: field-by-field equality with the authoritative slot
    // (StationInfo isn't PartialEq, so compare the rendered fields).
    assert_eq!(projected.slots[0].item_count, cached.slots()[0].item_count);
    assert_eq!(projected.slots[0].config, cached.slots()[0].config);
    assert_eq!(
        projected.config.slot_limit_config_id,
        cached.config().slot_limit_config_id
    );

    assert!(
        view.projected_station(segment_id, factory_types::StationId::new(99))
            .is_none(),
        "unobserved station projects to None",
    );
}

#[test]
fn projection_does_not_affect_state_hash_station() {
    use factory_client::factory_core::drone::SlotMode;

    let (mut client, segment_id, station_id, _cfg) = setup_station_projection_client(100);
    let world_id = WorldId(0);
    let slot = factory_types::StationSlotId(0);

    let hash_before = client.universe().world_state_hash(world_id);
    client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::StationSlotRemoveItems {
                    station: ext_station(station_id),
                    slot,
                    quantity: 30,
                },
                SegmentOp::SetStationSlotMode {
                    station: ext_station(station_id),
                    slot,
                    mode: SlotMode::Demand,
                },
            ],
        )
        .unwrap();
    {
        let view = client.render_view();
        let _ = view.projected_station(segment_id, station_id);
    }
    assert_eq!(
        hash_before,
        client.universe().world_state_hash(world_id),
        "station projection must not influence the sim state_hash",
    );
}

#[test]
fn station_config_op_reconfig_rejected_snaps_back() {
    use factory_client::factory_core::drone::SlotMode;

    let (mut client, segment_id, station_id, _cfg) = setup_station_projection_client(0);
    let world_id = WorldId(0);
    let slot = factory_types::StationSlotId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::SetStationSlotMode {
                station: ext_station(station_id),
                slot,
                mode: SlotMode::Demand,
            }],
        )
        .unwrap()
        .request_id;
    assert_eq!(client.services().overlay().pending_count(), 1);

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 41);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![SegmentOp::SetStationSlotMode {
            station: ext_station(station_id),
            slot,
            mode: SlotMode::Demand,
        }],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![(
            0,
            factory_protocol::mutation::OperationFailureInfo {
                reason: "reconfig_rejected".to_string(),
                is_dependency_failure: false,
            },
        )],
        op_results: vec![None],
    };
    let outputs = client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });

    assert!(
        outputs.iter().any(|o| matches!(
            o,
            ClientOutput::PendingOpFailedAtApply { request_id: r, op_index: 0, .. } if *r == request_id
        )),
        "a rejected station config op snaps back via PendingOpFailedAtApply",
    );
    assert_eq!(client.services().overlay().pending_count(), 0);
}

// =============================================================================
// PendingRemovals registry (#176 Phase 1) — the twin of PendingConstructions
// for `SegmentOp::Remove*`. Captured at submit; handle-matched apply-drop;
// reject / cancel teardown.
// =============================================================================

fn remove_storage_op() -> SegmentOp {
    SegmentOp::RemoveStorage {
        storage: factory_client::factory_core::world::StorageIdRef::existing(
            factory_types::StorageId::new(0),
            factory_types::StorageGeneration::ZERO,
        ),
        cascade: false,
    }
}

#[test]
fn pending_removals_capture_at_submit() {
    use factory_client::pending_removals::RemovalSpec;

    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![remove_storage_op()])
        .unwrap()
        .request_id;

    let entries: Vec<_> = client.services().pending_removals().iter().collect();
    assert_eq!(entries.len(), 1, "the Remove* op is captured");
    assert_eq!(entries[0].key.request_id, request_id);
    assert_eq!(entries[0].handle, None, "no handle pre-broadcast");
    assert!(matches!(entries[0].spec, RemovalSpec::Storage(_)));
    // Non-Remove ops don't land in the removal registry.
    assert!(
        factory_client::pending_removals::RemovalSpec::from_op(&SegmentOp::AddFluidNode).is_none()
    );
}

#[test]
fn pending_removals_handle_bound_and_dropped_on_applied() {
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![remove_storage_op()])
        .unwrap()
        .request_id;

    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 51);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));
    assert_eq!(
        client
            .services()
            .pending_removals()
            .iter()
            .next()
            .unwrap()
            .handle,
        Some(handle),
        "handle bound on the scheduled broadcast",
    );

    let applied = AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };
    client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![applied]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        client.services().pending_removals().is_empty(),
        "the matching-handle apply drops the removal ghost",
    );
}

#[test]
fn pending_removals_not_dropped_by_cross_client_collision() {
    // Handle-matched apply-drop: a foreign apply sharing our request_id but
    // a different handle must not drop our removal ghost.
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);

    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![remove_storage_op()])
        .unwrap()
        .request_id;
    let our_handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 52);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle: our_handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));

    let foreign = AppliedSegmentMutation {
        request_id,
        handle: ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 888),
        segment_id,
        operations: vec![],
        id_mappings: SegmentIdMappings::default(),
        item_loss: factory_client::factory_core::world::ItemLossReport::default(),
        operation_failures: vec![],
        op_results: vec![],
    };
    client.process(ClientInput::ReceiveTick {
        tick: 0,
        segment_mutations_applied: Arc::from(vec![foreign]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert_eq!(
        client.services().pending_removals().iter().count(),
        1,
        "cross-client apply with a colliding request_id must NOT drop our removal ghost",
    );
}

#[test]
fn pending_removals_dropped_on_reject_and_cancel() {
    // Reject drops the entry (keyed by request_id).
    let (mut client, segment_id) = setup_networked_client();
    let world_id = WorldId(0);
    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![remove_storage_op()])
        .unwrap()
        .request_id;
    client.process(ClientInput::ReceiveSegmentMutationRejected(
        SegmentMutationRejected {
            request_id,
            error: SegmentMutationErrorKind::SegmentNotAssigned,
        },
    ));
    assert!(
        client.services().pending_removals().is_empty(),
        "rejected request drops the removal ghost",
    );

    // Cancel drops the entry (keyed by handle).
    let request_id = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(segment_id, vec![remove_storage_op()])
        .unwrap()
        .request_id;
    let handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 53);
    client.process(ClientInput::ReceiveSegmentMutationScheduled(
        SegmentMutationScheduled {
            request_id,
            handle,
            origin: factory_protocol::ScheduledMutationOrigin::Client(factory_protocol::ClientId(
                0,
            )),
            segment_id,
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 0,
            apply_at_tick: 2,
        },
    ));
    let cancel_at_tick = client.current_tick() + 1;
    client.process(ClientInput::ReceiveCancelled(Cancelled {
        handle,
        reason: CancellationReason::ClientRequested,
        cancel_at_tick,
    }));
    client.process(ClientInput::ReceiveTick {
        tick: cancel_at_tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from([]),
    });
    assert!(
        client.services().pending_removals().is_empty(),
        "cancelled mutation drops the removal ghost",
    );
}

#[test]
fn structural_only_batch_respects_shared_registry_cap() {
    // `Add*`/`Remove*` ops aren't overlay-predicted, so without the
    // parallel registry cap a structural-only batch would grow
    // `PendingRemovals` without bound. The registries share the overlay's
    // cap; an over-cap structural batch is rejected transactionally
    // (nothing committed, nothing on the wire).
    let (mut client, segment_id, _factory_id, _cfg) =
        setup_factory_projection_client(vec![(1, 2)], vec![(2, 3)], 4);
    let world_id = WorldId(0);
    // Shrink the shared cap so a two-op removal batch overflows it.
    client.services_mut().overlay_mut().set_capacity(1);

    let result = client
        .world_mut(world_id)
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![
                SegmentOp::RemoveFactory {
                    factory: ext_factory(FactoryId::new(0)),
                    cascade: false,
                },
                SegmentOp::RemoveFactory {
                    factory: ext_factory(FactoryId::new(1)),
                    cascade: false,
                },
            ],
        );
    assert!(
        matches!(
            result,
            Err(WorldMutationError::PendingRegistryFull {
                attempted: 2,
                cap: 1,
                ..
            })
        ),
        "structural-only batch over the shared cap is rejected: {result:?}",
    );
    assert!(
        client.services().pending_removals().is_empty(),
        "rejection is transactional — nothing captured",
    );
}

#[test]
fn networked_client_mirrors_dimensional_advisory() {
    // GH #198 D3b — the welcome `SendDimensional` snapshot feeds the client's
    // thin `DimensionalPoolMirror` via `apply_dimensional_advisory`, read back
    // through `dimensional()`. Proves the `NetworkedClient` → `ClientServices`
    // delegation of the advisory pool mirror end-to-end against a real server.
    use factory_client::factory_core::world::Universe;
    use factory_server::{DedicatedServer, ServerOutput};

    const IRON: u16 = 3;
    let mut server = DedicatedServer::new(Universe::new_sequential());
    server.dimensional_mut().set_cap(IRON, 500);
    assert_eq!(server.dimensional_mut().deposit(IRON, 200), 200);

    let outputs = server.process(ServerInput::ClientConnected {
        client: ClientHandle(1),
    });
    let payload = outputs
        .into_iter()
        .find_map(|o| match o {
            ServerOutput::SendDimensional { payload, .. } => Some(payload),
            _ => None,
        })
        .expect("welcome stream carries a SendDimensional snapshot");

    let mut client = NetworkedClient::new();
    assert_eq!(client.dimensional().balance(IRON), 0, "mirror starts empty");
    client.apply_dimensional_advisory(&payload).unwrap();
    assert_eq!(client.dimensional().balance(IRON), 200);
    assert_eq!(client.dimensional().cap(IRON), Some(500));
}
