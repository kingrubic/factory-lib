//! Integration tests: server + client(s) running in-process without serialization.
//!
//! Validates end-to-end mutation flow between `DedicatedServer` (server) and
//! `NetworkedClient` (client) by passing `ServerInput`/`ServerOutput`/
//! `ClientInput`/`ClientOutput` directly.

use factory_client::{ClientInput, ClientOutput, NetworkedClient};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::{StorageSpec, Universe};
use factory_protocol::mutation::{CommitMode, MutationOp, MutationRequest};
use factory_server::{ClientHandle, ClientSyncState, DedicatedServer, ServerInput, ServerOutput};
use factory_types::{SegmentId, SlotLimitConfigId, StorageId, StorageRef};

/// A test harness that runs a server and multiple clients in-process.
#[allow(dead_code)]
struct TestHarness {
    server: DedicatedServer,
    clients: Vec<(ClientHandle, NetworkedClient)>,
    segment_id: SegmentId,
    cfg: SlotLimitConfigId,
    next_request_id: u64,
}

impl TestHarness {
    /// Creates a harness with one server segment and N clients assigned to it.
    fn new(num_clients: usize) -> Self {
        let mut universe = Universe::new();
        let power_node = {
            let __w = universe.sole_world().unwrap();
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let _network = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(universe.sole_world().unwrap())
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, universe.sole_world().unwrap());
        let segment_id = universe
            .add_segment(universe.sole_world().unwrap(), segment)
            .unwrap();

        let mut server = DedicatedServer::new(universe);

        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);

            // Assign client on server side
            server.process(ServerInput::AssignClient {
                client: handle,
                worlds: vec![factory_types::WorldId(0)],
            });

            // Set up client with matching initial state (manually driven,
            // bypassing the welcome handshake — this is NOT a listen-host,
            // just a detached networked client stub for harness testing).
            let mut client = NetworkedClient::new_standalone();
            client.add_slot_limit_config(SlotLimitConfig::unlimited());
            let client_segment = SegmentBuilder::new()
                .storage(100, cfg)
                .build_for_world(client.universe(), client.universe().sole_world().unwrap());
            let world = client.sole_world().unwrap();
            client
                .world_mut(world)
                .unwrap()
                .insert_segment(segment_id, client_segment)
                .unwrap();

            clients.push((handle, client));
        }

        Self {
            server,
            clients,
            segment_id,
            cfg,
            next_request_id: 0,
        }
    }

    /// Run one tick: server force_tick → dispatch outputs to all clients → forward acks.
    fn tick(&mut self) {
        let server_outputs = self.server.force_tick();
        let client_outputs = self.dispatch_server_outputs(&server_outputs);
        self.forward_client_acks(&client_outputs);
    }

    /// Submit a mutation from a client to the server, dispatch server responses.
    fn submit_mutation(&mut self, client_index: usize, ops: Vec<MutationOp>) -> u64 {
        let (handle, _) = self.clients[client_index];
        let request_id = self.next_request_id;
        self.next_request_id += 1;

        let request = MutationRequest {
            request_id,
            segment_id: self.segment_id,
            operations: ops,
            operation_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        };

        let outputs = self.server.process(ServerInput::ClientMutation {
            client: handle,
            request,
        });
        self.dispatch_server_outputs(&outputs);

        request_id
    }

    /// Dispatch server outputs to the appropriate clients.
    /// Returns `(client_handle, client_outputs)` pairs for further processing.
    fn dispatch_server_outputs(
        &mut self,
        outputs: &[ServerOutput],
    ) -> Vec<(ClientHandle, Vec<ClientOutput>)> {
        let mut all_client_outputs = Vec::new();

        for output in outputs {
            match output {
                ServerOutput::SendTick {
                    client,
                    tick,
                    incoming_flights,
                    mutations_applied,
                    power_topology_applied: _,
                    world_checksums,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveTick {
                            tick: *tick,
                            incoming_flights: incoming_flights.clone(),
                            mutations_applied: mutations_applied.clone(),
                            power_topology_applied: vec![],
                            world_checksums: world_checksums.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::BroadcastMutationScheduled(scheduled) => {
                    for (handle, client) in &mut self.clients {
                        let co = client
                            .process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::RejectMutation { client, rejection } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveMutationRejected(rejection.clone()));
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::SendUniverseSnapshot {
                    client,
                    snapshot,
                    pending_mutations,
                    pending_power_topology,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveUniverseSnapshot {
                            snapshot: snapshot.clone(),
                            pending_mutations: pending_mutations.clone(),
                            pending_power_topology: pending_power_topology.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                _ => {}
            }
        }

        all_client_outputs
    }

    /// Forward client tick acks back to the server.
    fn forward_client_acks(&mut self, client_outputs: &[(ClientHandle, Vec<ClientOutput>)]) {
        for (handle, outputs) in client_outputs {
            for output in outputs {
                if let ClientOutput::SendTickAck { tick } = output {
                    self.server.process(ServerInput::ClientTickAck {
                        client: *handle,
                        tick: *tick,
                    });
                }
            }
        }
    }

    /// Get storage count for a client's view of the segment.
    fn client_storage_count(&self, client_index: usize) -> usize {
        let client = &self.clients[client_index].1;
        let world = client.sole_world().unwrap();
        client
            .world(world)
            .unwrap()
            .storage_count(self.segment_id)
            .unwrap()
    }

    /// Get storage count from the server's universe.
    fn server_storage_count(&self) -> usize {
        self.server
            .universe()
            .storage_count(self.segment_id)
            .unwrap()
    }
}

// =============================================================================
// Tests
// =============================================================================

#[test]
fn mutation_propagates_to_all_clients() {
    let mut h = TestHarness::new(2);

    // Both clients and server start with 1 storage
    assert_eq!(h.server_storage_count(), 1);
    assert_eq!(h.client_storage_count(0), 1);
    assert_eq!(h.client_storage_count(1), 1);

    // Client A submits a mutation to add a storage
    h.submit_mutation(
        0,
        vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );

    // Tick once — mutation gets applied on server and distributed to clients
    // (default delay = 1, so apply_at_tick = current + 1 = tick 2)
    h.tick(); // tick 1 → applies mutations at tick 2... wait, let me think about timing.

    // The default delay is 1, so if submitted at tick 0 (current_tick),
    // apply_at_tick = 0 + 1 = 1. The server applies mutations at current_tick + 1
    // before universe.run(). First tick: current_tick = 0, applies mutations at tick 1.
    // So after first tick, the mutation should be applied.
    assert_eq!(h.server_storage_count(), 2);

    // Clients should also have applied the mutation (via scheduled_mutations)
    assert_eq!(h.client_storage_count(0), 2);
    assert_eq!(h.client_storage_count(1), 2);
}

#[test]
fn invalid_mutation_rejected_no_state_change() {
    let mut h = TestHarness::new(1);

    // Submit mutation for a segment client isn't assigned to
    let (handle, _) = h.clients[0];
    let fake_segment = SegmentId::new(99, 0);
    let request = MutationRequest {
        request_id: 0,
        segment_id: fake_segment,
        operations: vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
        operation_metadata: vec![],
        commit_mode: CommitMode::Atomic,
    };

    let outputs = h.server.process(ServerInput::ClientMutation {
        client: handle,
        request,
    });

    // Should get a rejection
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::RejectMutation { .. }))
    );

    // No state change
    assert_eq!(h.server_storage_count(), 1);
    assert_eq!(h.client_storage_count(0), 1);
}

#[test]
fn two_clients_mutate_same_segment_both_succeed() {
    let mut h = TestHarness::new(2);

    // Both clients add a storage in the same tick window
    h.submit_mutation(
        0,
        vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );
    h.submit_mutation(
        1,
        vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );

    // Tick applies both mutations
    h.tick();

    // All three instances should agree: 1 original + 2 added = 3
    assert_eq!(h.server_storage_count(), 3);
    assert_eq!(h.client_storage_count(0), 3);
    assert_eq!(h.client_storage_count(1), 3);
}

#[test]
fn custom_delay_applies_at_correct_tick() {
    let mut h = TestHarness::new(1);

    // Set a 3-tick delay
    h.server.set_apply_delay(|_| 3);

    h.submit_mutation(
        0,
        vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );

    // Mutation submitted at tick 0, delay = 3, so apply_at_tick = 3
    // Tick 1: no change yet
    h.tick();
    assert_eq!(h.server_storage_count(), 1);
    assert_eq!(h.client_storage_count(0), 1);

    // Tick 2: still no change
    h.tick();
    assert_eq!(h.server_storage_count(), 1);
    assert_eq!(h.client_storage_count(0), 1);

    // Tick 3: mutation applied
    h.tick();
    assert_eq!(h.server_storage_count(), 2);
    assert_eq!(h.client_storage_count(0), 2);
}

#[test]
fn multiple_mutations_same_tick_all_applied() {
    let mut h = TestHarness::new(1);

    // Submit 3 mutations in quick succession (all same delay)
    for _ in 0..3 {
        h.submit_mutation(
            0,
            vec![MutationOp::AddStorage {
                spec: StorageSpec::new(500, h.cfg),
            }],
        );
    }

    h.tick();

    // 1 original + 3 added = 4
    assert_eq!(h.server_storage_count(), 4);
    assert_eq!(h.client_storage_count(0), 4);
}

#[test]
fn server_and_clients_stay_in_sync_over_many_ticks() {
    let mut h = TestHarness::new(2);

    // Run 10 ticks, adding a storage every other tick from alternating clients
    for i in 0..10 {
        if i % 2 == 0 {
            h.submit_mutation(
                i % 2,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, h.cfg),
                }],
            );
        }
        h.tick();
    }

    // All three should agree
    let server_count = h.server_storage_count();
    assert!(server_count > 1, "expected mutations to have been applied");
    assert_eq!(h.client_storage_count(0), server_count);
    assert_eq!(h.client_storage_count(1), server_count);
}

// =============================================================================
// Phase 6: Universe Snapshot Initial Sync Tests
// =============================================================================

/// Helper to create a server with a production chain that produces items.
fn setup_production_server() -> (DedicatedServer, SegmentId, SlotLimitConfigId) {
    let mut universe = Universe::new();
    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let item_a = 1u16;
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(item_a, 2, 30).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    let server = DedicatedServer::new(universe);
    (server, segment_id, cfg)
}

/// Helper to join a client via universe snapshot (the Phase 6 flow).
fn join_client_via_snapshot(
    server: &mut DedicatedServer,
    client_handle: ClientHandle,
    _segment_id: SegmentId,
) -> NetworkedClient {
    let outputs = server.process(ServerInput::AssignClient {
        client: client_handle,
        worlds: vec![factory_types::WorldId(0)],
    });

    let mut client = NetworkedClient::new();

    // Process all server outputs (welcome + snapshot)
    for output in &outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_segments,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_segments: assigned_segments.clone(),
                    initial_tick: *initial_tick,
                });
            }
            ServerOutput::SendUniverseSnapshot {
                snapshot,
                pending_mutations,
                pending_power_topology,
                ..
            } => {
                let client_outputs = client.process(ClientInput::ReceiveUniverseSnapshot {
                    snapshot: snapshot.clone(),
                    pending_mutations: pending_mutations.clone(),
                    pending_power_topology: pending_power_topology.clone(),
                });
                // Should emit Ready
                assert!(
                    client_outputs
                        .iter()
                        .any(|o| matches!(o, ClientOutput::Ready)),
                    "expected Ready output after universe snapshot"
                );
            }
            _ => {}
        }
    }

    client
}

#[test]
fn late_join_client_receives_snapshot_and_matches_server() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    // Run server for 100 ticks to produce items
    for _ in 0..100 {
        server.force_tick();
    }

    // Verify server has produced items
    let server_items = server
        .universe()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(server_items > 0, "server should have produced items");

    // Late-join client B via universe snapshot
    let client_b = join_client_via_snapshot(&mut server, ClientHandle(2), segment_id);

    // Client should have same item count as server
    let client_items = client_b
        .world(client_b.sole_world().unwrap())
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(
        client_items, server_items,
        "client snapshot should match server state"
    );

    // Client should be at the same tick
    assert_eq!(client_b.current_tick(), server.current_tick());
}

#[test]
fn late_join_client_runs_in_sync_after_snapshot() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    // Run server for 100 ticks with client A
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    for _ in 0..100 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    }

    // Client B joins late at tick 100
    let handle_b = ClientHandle(2);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Run 100 more ticks with both clients
    for _ in 0..100 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);
    }

    // All three should agree on storage contents
    let server_items = server
        .universe()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let client_a_items = client_a
        .world(client_a.sole_world().unwrap())
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let client_b_items = client_b
        .world(client_b.sole_world().unwrap())
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();

    assert_eq!(client_a_items, server_items);
    assert_eq!(client_b_items, server_items);
}

#[test]
fn snapshot_includes_pending_mutations() {
    let (mut server, segment_id, cfg) = setup_production_server();

    // Set a 5-tick delay
    server.set_apply_delay(|_| 5);

    // Client A joins
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Submit a mutation (will be scheduled for tick 0 + 5 = 5)
    let request = MutationRequest {
        request_id: 42,
        segment_id,
        operations: vec![MutationOp::AddStorage {
            spec: StorageSpec::new(500, cfg),
        }],
        operation_metadata: vec![None],
        commit_mode: CommitMode::Atomic,
    };
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request,
    });
    // Dispatch broadcast to client A
    for output in &outputs {
        if let ServerOutput::BroadcastMutationScheduled(scheduled) = output {
            client_a.process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
        }
    }

    // Run 2 ticks (mutation not yet applied — apply_at_tick = 5)
    for _ in 0..2 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    }

    // Client B joins while mutation is still pending
    let handle_b = ClientHandle(2);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Verify pending mutation count on client B
    let world_b = client_b.host().universe().sole_world().unwrap();
    assert_eq!(
        client_b
            .world_mut(world_b)
            .unwrap()
            .mutations()
            .scheduled_segment_count(),
        1,
        "client B should have received the pending mutation"
    );

    // Run until the mutation applies (tick 5)
    for _ in 0..3 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);
    }

    // All three should have the new storage
    assert_eq!(server.universe().storage_count(segment_id).unwrap(), 2);
    assert_eq!(
        client_a
            .world(client_a.sole_world().unwrap())
            .unwrap()
            .storage_count(segment_id)
            .unwrap(),
        2
    );
    assert_eq!(
        client_b
            .world(client_b.sole_world().unwrap())
            .unwrap()
            .storage_count(segment_id)
            .unwrap(),
        2
    );
}

/// A late-joining client must receive the pending power-topology queue
/// in its snapshot, so scheduled requests apply at the same tick on the
/// late joiner as on the server and earlier clients.
///
/// Power-topology uses a fixed 1-tick apply delay (no configurable
/// `set_apply_delay` hook today), so this test exercises the same-tick
/// window: submit the request, have the late client join the universe
/// *before* the next tick fires, and verify the snapshot carries the
/// scheduled request.
#[test]
fn snapshot_includes_pending_power_topology() {
    use factory_protocol::power_topology::{PowerNodeIdRef, PowerTopologyOp, PowerTopologyRequest};

    let (mut server, segment_id, _cfg) = setup_production_server();

    // Client A joins.
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Submit a power-topology request (apply_at_tick = current + 1).
    let request = PowerTopologyRequest {
        request_id: 77,
        world_id: server.universe().sole_world().unwrap(),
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
    let outputs = server.process(ServerInput::ClientPowerTopology {
        client: handle_a,
        request,
    });
    for output in &outputs {
        if let ServerOutput::BroadcastPowerTopologyScheduled(scheduled) = output {
            client_a.process(ClientInput::ReceivePowerTopologyScheduled(
                scheduled.clone(),
            ));
        }
    }

    // Client B joins BEFORE the next tick fires — the request is still
    // in `pending_power_topology`. Its snapshot must rehydrate the
    // scheduled request so client B applies it at the same tick as A.
    let handle_b = ClientHandle(2);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    let world_b = client_b.host().universe().sole_world().unwrap();
    assert_eq!(
        client_b
            .world_mut(world_b)
            .unwrap()
            .mutations()
            .scheduled_power_topology_count(),
        1,
        "client B's snapshot should have rehydrated the pending power-topology request",
    );

    // Run the apply tick and verify all three ended up with the same
    // power-network state (both request-allocated nodes share one network).
    let tick_outputs = server.force_tick();
    // Intercept the SendTick to capture id_mappings from AppliedPowerTopology
    // (handle_a's tick carries it; the applied envelope is broadcast).
    let applied = tick_outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::SendTick {
                power_topology_applied,
                ..
            } => power_topology_applied
                .iter()
                .find(|a| a.request_id == 77)
                .cloned(),
            _ => None,
        })
        .expect("expected AppliedPowerTopology for request_id=77");
    assert!(applied.op_failures.is_empty(), "{:?}", applied.op_failures);
    assert_eq!(applied.id_mappings.power_nodes.len(), 2);
    dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);

    let world = server.universe().sole_world().unwrap();
    let new_node_a = factory_types::PowerNodeRef::new(world, applied.id_mappings.power_nodes[0].1);
    let new_node_b = factory_types::PowerNodeRef::new(world, applied.id_mappings.power_nodes[1].1);
    let server_net_a = server
        .universe()
        .world(world)
        .unwrap()
        .network_for_node(new_node_a);
    let server_net_b = server
        .universe()
        .world(world)
        .unwrap()
        .network_for_node(new_node_b);
    assert!(
        server_net_a.is_some(),
        "post-apply server node_a must be in a network"
    );
    assert_eq!(
        server_net_a, server_net_b,
        "post-apply server nodes must share a network",
    );
    for (label, c) in [("client_a", &client_a), ("client_b", &client_b)] {
        let w = c.host().universe().sole_world().unwrap();
        let net_a = c.world(w).unwrap().network_for_node(new_node_a);
        let net_b = c.world(w).unwrap().network_for_node(new_node_b);
        assert_eq!(net_a, server_net_a, "{label}: node_a network mismatch");
        assert_eq!(net_b, server_net_b, "{label}: node_b network mismatch");
    }
}

#[test]
fn snapshot_replaces_load_segment_flow() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    // Client joins in networked mode
    let mut client = NetworkedClient::new();
    assert_eq!(client.state(), factory_client::ClientState::AwaitingWelcome);

    let outputs = server.process(ServerInput::AssignClient {
        client: ClientHandle(1),
        worlds: vec![factory_types::WorldId(0)],
    });

    // Process welcome first
    for output in &outputs {
        if let ServerOutput::SendWelcome {
            assigned_segments,
            initial_tick,
            ..
        } = output
        {
            client.process(ClientInput::ReceiveWelcome {
                assigned_segments: assigned_segments.clone(),
                initial_tick: *initial_tick,
            });
        }
    }

    // Client should be in LoadingSegments state
    assert!(matches!(
        client.state(),
        factory_client::ClientState::LoadingSegments { .. }
    ));

    // Process the universe snapshot — should transition directly to Running
    for output in &outputs {
        if let ServerOutput::SendUniverseSnapshot {
            snapshot,
            pending_mutations,
            pending_power_topology,
            ..
        } = output
        {
            client.process(ClientInput::ReceiveUniverseSnapshot {
                snapshot: snapshot.clone(),
                pending_mutations: pending_mutations.clone(),
                pending_power_topology: pending_power_topology.clone(),
            });
        }
    }

    assert_eq!(client.state(), factory_client::ClientState::Running);

    // Client should have the segment
    assert!(
        client
            .world(client.sole_world().unwrap())
            .unwrap()
            .storage_count(segment_id)
            .is_some()
    );
}

#[test]
fn multiple_segments_snapshot_sync() {
    let mut universe = Universe::new();
    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let item_a = 1u16;
    let item_b = 2u16;

    // Create two segments with different production chains
    let segment1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(item_a, 2, 30).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());
    let seg_id_1 = universe
        .add_segment(universe.sole_world().unwrap(), segment1)
        .unwrap();

    let segment2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(item_b, 3, 20).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());
    let seg_id_2 = universe
        .add_segment(universe.sole_world().unwrap(), segment2)
        .unwrap();

    let mut server = DedicatedServer::new(universe);

    // Run 200 ticks
    for _ in 0..200 {
        server.force_tick();
    }

    // Late-join client with both segments
    let handle = ClientHandle(1);
    let outputs = server.process(ServerInput::AssignClient {
        client: handle,
        worlds: vec![factory_types::WorldId(0)],
    });

    let mut client = NetworkedClient::new();
    for output in &outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_segments,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_segments: assigned_segments.clone(),
                    initial_tick: *initial_tick,
                });
            }
            ServerOutput::SendUniverseSnapshot {
                snapshot,
                pending_mutations,
                pending_power_topology,
                ..
            } => {
                client.process(ClientInput::ReceiveUniverseSnapshot {
                    snapshot: snapshot.clone(),
                    pending_mutations: pending_mutations.clone(),
                    pending_power_topology: pending_power_topology.clone(),
                });
            }
            _ => {}
        }
    }

    // Both segments should have items
    let s1_server = server
        .universe()
        .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
        .unwrap();
    let s2_server = server
        .universe()
        .storage_item_count(StorageRef::new(seg_id_2, StorageId::new(0)))
        .unwrap();

    assert_eq!(
        client
            .world(client.sole_world().unwrap())
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
            .unwrap(),
        s1_server
    );
    assert_eq!(
        client
            .world(client.sole_world().unwrap())
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_2, StorageId::new(0)))
            .unwrap(),
        s2_server
    );

    // Run 100 more ticks in sync
    for _ in 0..100 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle, &mut client);
    }

    // Still in sync
    let s1_after = server
        .universe()
        .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
        .unwrap();
    let s2_after = server
        .universe()
        .storage_item_count(StorageRef::new(seg_id_2, StorageId::new(0)))
        .unwrap();

    assert_eq!(
        client
            .world(client.sole_world().unwrap())
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
            .unwrap(),
        s1_after
    );
    assert_eq!(
        client
            .world(client.sole_world().unwrap())
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_2, StorageId::new(0)))
            .unwrap(),
        s2_after
    );
}

#[test]
fn snapshot_sync_after_mutations_applied() {
    let (mut server, segment_id, cfg) = setup_production_server();

    // Client A joins and adds some storages
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Add 3 storages via mutations
    for i in 0..3 {
        let request = MutationRequest {
            request_id: i,
            segment_id,
            operations: vec![MutationOp::AddStorage {
                spec: StorageSpec::new(500, cfg),
            }],
            operation_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        };
        let outputs = server.process(ServerInput::ClientMutation {
            client: handle_a,
            request,
        });
        for output in &outputs {
            if let ServerOutput::BroadcastMutationScheduled(scheduled) = output {
                client_a.process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
            }
        }
    }

    // Run enough ticks for mutations to apply
    for _ in 0..5 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    }

    // Server should have 1 + 3 = 4 storages
    assert_eq!(server.universe().storage_count(segment_id).unwrap(), 4);

    // Client B joins after mutations
    let handle_b = ClientHandle(2);
    let client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Client B should see 4 storages from the snapshot
    assert_eq!(
        client_b
            .world(client_b.sole_world().unwrap())
            .unwrap()
            .storage_count(segment_id)
            .unwrap(),
        4
    );
}

/// Dispatch server outputs to a single client WITHOUT forwarding acks (simulates
/// a client that processes ticks but whose acks are lost/delayed).
fn dispatch_to_client_no_ack(
    outputs: &[ServerOutput],
    handle: ClientHandle,
    client: &mut NetworkedClient,
) {
    for output in outputs {
        match output {
            ServerOutput::SendTick {
                client: c,
                tick,
                incoming_flights,
                mutations_applied,
                power_topology_applied: _,
                world_checksums,
            } if *c == handle => {
                client.process(ClientInput::ReceiveTick {
                    tick: *tick,
                    incoming_flights: incoming_flights.clone(),
                    mutations_applied: mutations_applied.clone(),
                    power_topology_applied: vec![],
                    world_checksums: world_checksums.clone(),
                });
            }
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                client.process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
            }
            ServerOutput::SendUniverseSnapshot {
                client: c,
                snapshot,
                pending_mutations,
                pending_power_topology,
            } if *c == handle => {
                client.process(ClientInput::ReceiveUniverseSnapshot {
                    snapshot: snapshot.clone(),
                    pending_mutations: pending_mutations.clone(),
                    pending_power_topology: pending_power_topology.clone(),
                });
            }
            _ => {}
        }
    }
}

/// Dispatch server outputs to a single client, forwarding acks back to the server.
fn dispatch_to_client(
    server: &mut DedicatedServer,
    outputs: &[ServerOutput],
    handle: ClientHandle,
    client: &mut NetworkedClient,
) {
    for output in outputs {
        match output {
            ServerOutput::SendTick {
                client: c,
                tick,
                incoming_flights,
                mutations_applied,
                power_topology_applied: _,
                world_checksums,
            } if *c == handle => {
                let client_outputs = client.process(ClientInput::ReceiveTick {
                    tick: *tick,
                    incoming_flights: incoming_flights.clone(),
                    mutations_applied: mutations_applied.clone(),
                    power_topology_applied: vec![],
                    world_checksums: world_checksums.clone(),
                });
                for co in &client_outputs {
                    if let ClientOutput::SendTickAck { tick } = co {
                        server.process(ServerInput::ClientTickAck {
                            client: handle,
                            tick: *tick,
                        });
                    }
                }
            }
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                client.process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
            }
            ServerOutput::RejectMutation {
                client: c,
                rejection,
            } if *c == handle => {
                client.process(ClientInput::ReceiveMutationRejected(rejection.clone()));
            }
            ServerOutput::SendUniverseSnapshot {
                client: c,
                snapshot,
                pending_mutations,
                pending_power_topology,
            } if *c == handle => {
                client.process(ClientInput::ReceiveUniverseSnapshot {
                    snapshot: snapshot.clone(),
                    pending_mutations: pending_mutations.clone(),
                    pending_power_topology: pending_power_topology.clone(),
                });
            }
            _ => {}
        }
    }
}

// =============================================================================
// Phase 7: Drift Detection & Resync Tests
// =============================================================================

#[test]
fn healthy_client_stays_healthy() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let mut client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Run 50 ticks with acks forwarded — client should stay Healthy
    for _ in 0..50 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle, &mut client);
    }

    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::Healthy)
    );
}

// -----------------------------------------------------------------------------
// Resync + liveness tests
//
// Resync is client-initiated as of Refactor A Phase 2+4: the server never
// sends a snapshot speculatively based on drift. Liveness is enforced as a
// hard timeout (`LIVENESS_TIMEOUT_TICKS`) independent of resync state; a
// separate `RESYNC_TIMEOUT` governs how long the server waits for the ack
// after shipping a resync snapshot.
// -----------------------------------------------------------------------------

/// Submitting a `ClientRequestResync` triggers a `SendUniverseSnapshot` for that
/// client and transitions it to `AwaitingResync`.
#[test]
fn client_request_resync_emits_snapshot() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let _client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Run a few ticks so the client's last-ack tick is non-zero.
    for _ in 0..5 {
        server.force_tick();
    }

    let outputs = server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: 0xDEADBEEF,
    });

    let saw_snapshot = outputs.iter().any(|o| {
        matches!(
            o,
            ServerOutput::SendUniverseSnapshot { client: c, .. } if *c == handle
        )
    });
    assert!(
        saw_snapshot,
        "ClientRequestResync should produce a SendUniverseSnapshot for the requesting client"
    );
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync),
        "client should be AwaitingResync after receiving snapshot"
    );
}

/// A duplicate `ClientRequestResync` from a client that is already
/// `AwaitingResync` is silently dropped: no additional snapshot is shipped
/// until the first one is acked or times out.
#[test]
fn duplicate_resync_request_while_awaiting_is_rate_limited() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let _client = join_client_via_snapshot(&mut server, handle, segment_id);

    // First request ships a snapshot.
    let first = server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: 0,
        local_checksum: 0,
    });
    assert!(first.iter().any(|o| matches!(
        o,
        ServerOutput::SendUniverseSnapshot { client: c, .. } if *c == handle
    )));
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Second request (while still AwaitingResync) must be dropped.
    let second = server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: 0,
        local_checksum: 0,
    });
    assert!(
        !second.iter().any(|o| matches!(
            o,
            ServerOutput::SendUniverseSnapshot { client: c, .. } if *c == handle
        )),
        "duplicate resync request should not produce a second snapshot"
    );
}

/// After a client-initiated resync + client ack, the client transitions back
/// to `Healthy` and the server resumes normal operation.
#[test]
fn resync_recovers_client_to_healthy() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let mut client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Run a few ticks acking normally.
    for _ in 0..10 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle, &mut client);
    }

    // Client requests resync, dispatch the snapshot to the client (no ack yet).
    let outputs = server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: 0,
    });
    dispatch_to_client_no_ack(&outputs, handle, &mut client);

    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Next normal tick: client acks, transitions back to Healthy.
    let outputs = server.force_tick();
    dispatch_to_client(&mut server, &outputs, handle, &mut client);

    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::Healthy)
    );
}

/// If a client requests resync but then never acks, the server disconnects
/// it after `RESYNC_TIMEOUT` ticks.
#[test]
fn resync_timeout_disconnects_client() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let _client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Trigger resync.
    server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: 0,
        local_checksum: 0,
    });
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Advance well past RESYNC_TIMEOUT (= 600).
    let mut saw_disconnect = false;
    for _ in 0..601 {
        let outputs = server.force_tick();
        if outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::DisconnectClient { client: c, .. } if *c == handle
            )
        }) {
            saw_disconnect = true;
            break;
        }
    }
    assert!(
        saw_disconnect,
        "server should have emitted DisconnectClient after resync timeout"
    );
}

/// After a client-initiated resync and subsequent recovery, universe state stays
/// in sync between server and client across continued ticks.
#[test]
fn resync_state_correctness_after_recovery() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let mut client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Run 100 ticks normally.
    for _ in 0..100 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle, &mut client);
    }

    let server_items_before = server
        .universe()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(server_items_before > 0);

    // Client requests resync, gets snapshot, transitions AwaitingResync.
    let outputs = server.process(ServerInput::ClientRequestResync {
        world: factory_types::WorldId(0),
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: 0,
    });
    dispatch_to_client_no_ack(&outputs, handle, &mut client);
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Client acks to recover.
    let outputs = server.force_tick();
    dispatch_to_client(&mut server, &outputs, handle, &mut client);
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::Healthy)
    );

    // Continue in sync.
    for _ in 0..100 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle, &mut client);
    }

    let server_items = server
        .universe()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let client_items = client
        .world(client.sole_world().unwrap())
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(
        client_items, server_items,
        "client and server should be in sync after resync recovery"
    );
    assert!(
        server_items > server_items_before,
        "production should have continued during and after resync"
    );
}

/// A client that goes silent (no acks, no resync requests) is disconnected
/// after `LIVENESS_TIMEOUT_TICKS`. Another client that is acking normally
/// stays healthy and is not affected.
#[test]
fn liveness_timeout_disconnects_silent_client_without_affecting_others() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle_live = ClientHandle(1);
    let mut client_live = join_client_via_snapshot(&mut server, handle_live, segment_id);

    let handle_silent = ClientHandle(2);
    let _client_silent = join_client_via_snapshot(&mut server, handle_silent, segment_id);

    // Run 601 ticks. The live client acks every tick; the silent one never does.
    let mut saw_disconnect_silent = false;
    for _ in 0..601 {
        let outputs = server.force_tick();
        dispatch_to_client(&mut server, &outputs, handle_live, &mut client_live);
        if outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::DisconnectClient { client: c, .. } if *c == handle_silent
            )
        }) {
            saw_disconnect_silent = true;
        }
    }

    assert!(
        saw_disconnect_silent,
        "silent client should be disconnected on liveness timeout"
    );
    assert_eq!(
        server.client_sync_state(handle_live),
        Some(ClientSyncState::Healthy),
        "live client should remain Healthy while the silent one times out"
    );
}

// =============================================================================
// Wire-ingress generation validation (Phase 3)
// =============================================================================

/// A wire mutation that claims the wrong generation on an `Existing` ref must
/// be rejected with `MutationErrorKind::StaleReference` and not alter state.
/// Drives the server directly to inspect the raw `ServerOutput::RejectMutation`
/// without going through the harness's client dispatch.
#[test]
fn wire_validation_rejects_stale_generation_claim() {
    use factory_core::world::FactoryIdRef;
    use factory_core::world::MutationOp as CoreMutationOp;
    use factory_core::world::mutation::FactorySpec;
    use factory_protocol::mutation::{MutationErrorKind, MutationRequest, WireRefKind};

    let mut h = TestHarness::new(1);

    // Add a factory so we have something with a real generation (0 for a
    // fresh slot).
    h.submit_mutation(
        0,
        vec![CoreMutationOp::AddFactory {
            spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, h.cfg),
        }],
    );
    h.tick();

    // Recover the newly-assigned factory id.
    let real_id = {
        let seg = h.server.universe().segment(h.segment_id).unwrap();
        let seg = seg.lock().unwrap();
        (0u16..u16::MAX)
            .map(factory_types::FactoryId::new)
            .find(|id| seg.factory_arrays().is_valid(*id))
            .expect("factory present after add")
    };

    // Submit a remove op with the wrong generation claim (999).
    let bad_request_id = 999u64;
    let client_handle = h.clients[0].0;
    let submit_outputs = h.server.process(ServerInput::ClientMutation {
        client: client_handle,
        request: MutationRequest {
            request_id: bad_request_id,
            segment_id: h.segment_id,
            operations: vec![CoreMutationOp::RemoveFactory {
                factory: FactoryIdRef::existing(real_id, 999),
                cascade: true,
            }],
            operation_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        },
    });

    // Drain a tick so any apply-time validation runs. Collect outputs from
    // both the submit and the tick so the test doesn't care whether the
    // reject lands at schedule time or apply time.
    let tick_outputs = h.server.force_tick();
    let all_outputs: Vec<_> = submit_outputs.into_iter().chain(tick_outputs).collect();

    // Factory still alive — the stale-gen remove must not have applied.
    let seg = h.server.universe().segment(h.segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert!(
        seg.factory_arrays().is_valid(real_id),
        "stale-generation remove must not have applied"
    );
    drop(seg);

    // Server emitted a RejectMutation for our bad request with the expected
    // StaleReference kind/fields.
    let reject = all_outputs.into_iter().find_map(|o| match o {
        ServerOutput::RejectMutation { rejection, .. }
            if rejection.request_id == bad_request_id =>
        {
            Some(rejection)
        }
        _ => None,
    });
    let reject = reject.expect("server should reject stale-gen mutation");
    match reject.error {
        MutationErrorKind::StaleReference {
            kind,
            claimed_gen,
            actual_gen,
            ..
        } => {
            assert_eq!(kind, WireRefKind::Factory);
            assert_eq!(claimed_gen, 999);
            assert_eq!(actual_gen, Some(0));
        }
        other => panic!("expected StaleReference, got {:?}", other),
    }
}

/// BestEffort apply: a mid-batch stale ref surfaces as a per-op
/// `operation_failures` entry while the other ops still apply. Prior to
/// Phase 3 follow-up, a single stale ref aborted the whole batch — this
/// test locks in the new per-op contract.
#[test]
fn wire_validation_best_effort_reports_per_op_stale_ref() {
    use factory_core::world::FactoryIdRef;
    use factory_core::world::MutationOp as CoreMutationOp;
    use factory_core::world::mutation::FactorySpec;
    use factory_protocol::mutation::MutationRequest;

    let mut h = TestHarness::new(1);

    // Add two factories so we have two real ids with known generation 0.
    h.submit_mutation(
        0,
        vec![
            CoreMutationOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, h.cfg),
            },
            CoreMutationOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, h.cfg),
            },
        ],
    );
    h.tick();

    let live_ids: Vec<factory_types::FactoryId> = {
        let seg = h.server.universe().segment(h.segment_id).unwrap();
        let seg = seg.lock().unwrap();
        (0u16..u16::MAX)
            .map(factory_types::FactoryId::new)
            .filter(|id| seg.factory_arrays().is_valid(*id))
            .take(2)
            .collect()
    };
    assert_eq!(live_ids.len(), 2);

    // BestEffort batch: op 0 removes factory[0] with valid gen, op 1
    // attempts to remove factory[1] with STALE gen (99), op 2 removes...
    // there's no factory[2], so instead op 2 is a no-op `ClearFactoryRecipe`
    // on factory[0] which now won't apply (the remove went first). Simpler:
    // use a single valid op and a single stale op.
    let client_handle = h.clients[0].0;
    let request_id = 1234u64;
    let _submit = h.server.process(ServerInput::ClientMutation {
        client: client_handle,
        request: MutationRequest {
            request_id,
            segment_id: h.segment_id,
            operations: vec![
                CoreMutationOp::RemoveFactory {
                    factory: FactoryIdRef::existing(live_ids[0], 0),
                    cascade: true,
                },
                CoreMutationOp::RemoveFactory {
                    factory: FactoryIdRef::existing(live_ids[1], 99),
                    cascade: true,
                },
            ],
            operation_metadata: vec![],
            commit_mode: CommitMode::BestEffort,
        },
    });
    let tick_outputs = h.server.force_tick();

    // Assertion: factory[0] IS removed (valid op applied), factory[1] is
    // still alive (stale op did not apply), AppliedMutation carries the
    // per-op failure for op 1.
    let seg = h.server.universe().segment(h.segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert!(
        !seg.factory_arrays().is_valid(live_ids[0]),
        "valid-gen remove should have applied (BestEffort partial success)"
    );
    assert!(
        seg.factory_arrays().is_valid(live_ids[1]),
        "stale-gen remove must not have applied"
    );
    drop(seg);

    // Locate the AppliedMutation carrying our request_id and verify
    // op_index = 1 is reported as a direct failure (not dependency).
    let applied = tick_outputs.into_iter().find_map(|o| match o {
        ServerOutput::SendTick {
            mutations_applied, ..
        } => mutations_applied
            .iter()
            .find(|m| m.request_id == request_id)
            .cloned(),
        _ => None,
    });
    let applied = applied.expect("AppliedMutation for request_id");
    assert_eq!(applied.operation_failures.len(), 1);
    let (failed_idx, info) = &applied.operation_failures[0];
    assert_eq!(*failed_idx, 1, "only op 1 should fail");
    assert!(
        !info.is_dependency_failure,
        "stale ref is a Direct failure, not DependencyFailed"
    );
    assert!(
        info.reason.contains("stale") || info.reason.to_lowercase().contains("factory"),
        "failure reason should mention stale/factory: {}",
        info.reason
    );
}

/// `AddEdge` with a stale router generation in an endpoint must be
/// rejected at wire ingress — before Phase 3 follow-up, `validate_wire_ops`
/// silently skipped `AddEdge` so generation claims on its endpoints were
/// dropped.
#[test]
fn wire_validation_rejects_stale_router_generation_in_add_edge() {
    use factory_core::logistics::RouterPortSlot;
    use factory_core::logistics::router::RouterPortKind;
    use factory_core::world::MutationOp as CoreMutationOp;
    use factory_core::world::RouterIdRef;
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, RouterSpec,
    };
    use factory_protocol::mutation::{MutationErrorKind, MutationRequest, WireRefKind};

    let mut h = TestHarness::new(1);

    // Add a router so it has a real generation.
    h.submit_mutation(
        0,
        vec![CoreMutationOp::AddRouter {
            spec: RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 1,
                rr_output_count: 0,
            },
        }],
    );
    h.tick();

    let router_id = {
        let seg = h.server.universe().segment(h.segment_id).unwrap();
        let seg = seg.lock().unwrap();
        (0u16..u16::MAX)
            .map(factory_types::RouterId::new)
            .find(|id| seg.router_arrays().is_valid(*id))
            .expect("router present after add")
    };

    // Submit an AddEdge whose `to` endpoint references the router with a
    // STALE generation (77).
    let bad_request_id = 7777u64;
    let client_handle = h.clients[0].0;
    let submit_outputs = h.server.process(ServerInput::ClientMutation {
        client: client_handle,
        request: MutationRequest {
            request_id: bad_request_id,
            segment_id: h.segment_id,
            operations: vec![CoreMutationOp::AddEdge {
                spec: PendingEdgeSpec {
                    from: BeltEndpointRef::Dangling,
                    to: BeltEndpointRef::Connected(ConnectionTarget::Router {
                        router: RouterIdRef::Existing {
                            id: router_id,
                            generation: 77,
                        },
                        slot: RouterPortSlot::append(RouterPortKind::Priority),
                    }),
                    belt_length: 128,
                    belt_speed: 1,
                },
            }],
            operation_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        },
    });

    // Server should emit RejectMutation with WireRefKind::Router.
    let reject = submit_outputs.into_iter().find_map(|o| match o {
        ServerOutput::RejectMutation { rejection, .. }
            if rejection.request_id == bad_request_id =>
        {
            Some(rejection)
        }
        _ => None,
    });
    let reject = reject.expect("server should reject AddEdge with stale router gen");
    match reject.error {
        MutationErrorKind::StaleReference {
            kind, claimed_gen, ..
        } => {
            assert_eq!(kind, WireRefKind::Router);
            assert_eq!(claimed_gen, 77);
        }
        other => panic!("expected StaleReference (Router), got {:?}", other),
    }
}
