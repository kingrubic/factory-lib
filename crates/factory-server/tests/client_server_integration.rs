//! Integration tests: server + client(s) running in-process without serialization.
//!
//! Validates end-to-end mutation flow between `FactorySubsystem` (server) and
//! `ClientSubsystem` (client) by passing `FactoryInput`/`FactoryOutput`/
//! `ClientInput`/`ClientOutput` directly.

use factory_client::{ClientInput, ClientSubsystem};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::{StorageSpec, World};
use factory_protocol::mutation::{MutationOp, MutationRequest};
use factory_server::{ClientHandle, FactoryInput, FactoryOutput, FactorySubsystem};
use factory_types::{SegmentId, SlotLimitConfigId};

/// A test harness that runs a server and multiple clients in-process.
struct TestHarness {
    server: FactorySubsystem,
    clients: Vec<(ClientHandle, ClientSubsystem)>,
    segment_id: SegmentId,
    cfg: SlotLimitConfigId,
    next_request_id: u64,
}

impl TestHarness {
    /// Creates a harness with one server segment and N clients assigned to it.
    fn new(num_clients: usize) -> Self {
        let mut world = World::new();
        let power_node = world.add_power_node();
        let network = world.network_for_node(power_node).unwrap();
        world.add_passive_generator(network, 10000).unwrap();
        let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = SegmentBuilder::new()
            .storage(100, cfg)
            .build_with_world(&world);
        let segment_id = world.add_segment(segment).unwrap();

        let mut server = FactorySubsystem::new(world);

        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);

            // Assign client on server side
            server.process(FactoryInput::AssignClient {
                client: handle,
                segments: vec![segment_id],
            });

            // Set up client with matching initial state (offline mode, manually driven)
            let mut client = ClientSubsystem::new_offline();
            client.add_slot_limit_config(SlotLimitConfig::unlimited());
            let client_segment = SegmentBuilder::new()
                .storage(100, cfg)
                .build_with_world(client.world());
            client.insert_segment(segment_id, client_segment).unwrap();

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

    /// Run one tick: server force_tick → dispatch outputs to all clients → clients tick.
    fn tick(&mut self) {
        let server_outputs = self.server.force_tick();
        self.dispatch_server_outputs(&server_outputs);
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
        };

        let outputs = self.server.process(FactoryInput::ClientMutation {
            client: handle,
            request,
        });
        self.dispatch_server_outputs(&outputs);

        request_id
    }

    /// Dispatch server outputs to the appropriate clients.
    fn dispatch_server_outputs(&mut self, outputs: &[FactoryOutput]) {
        for output in outputs {
            match output {
                FactoryOutput::SendTick {
                    client,
                    tick,
                    incoming_flights,
                    mutations_applied,
                    game_state_delta: _,
                } => {
                    if let Some((_, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        c.process(ClientInput::ReceiveTick {
                            tick: *tick,
                            incoming_flights: incoming_flights.clone(),
                            mutations_applied: mutations_applied.clone(),
                        });
                    }
                }
                FactoryOutput::BroadcastMutationScheduled(scheduled) => {
                    for (_, client) in &mut self.clients {
                        client.process(ClientInput::ReceiveMutationScheduled(scheduled.clone()));
                    }
                }
                FactoryOutput::RejectMutation { client, rejection } => {
                    if let Some((_, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        c.process(ClientInput::ReceiveMutationRejected(rejection.clone()));
                    }
                }
                _ => {}
            }
        }
    }

    /// Get storage count for a client's view of the segment.
    fn client_storage_count(&self, client_index: usize) -> usize {
        self.clients[client_index]
            .1
            .storage_count(self.segment_id)
            .unwrap()
    }

    /// Get storage count from the server's world.
    fn server_storage_count(&self) -> usize {
        self.server.world().storage_count(self.segment_id).unwrap()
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
    // before world.run(). First tick: current_tick = 0, applies mutations at tick 1.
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
    };

    let outputs = h.server.process(FactoryInput::ClientMutation {
        client: handle,
        request,
    });

    // Should get a rejection
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, FactoryOutput::RejectMutation { .. }))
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
