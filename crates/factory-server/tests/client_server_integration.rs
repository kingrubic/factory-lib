//! Integration tests: server + client(s) running in-process without serialization.
//!
//! Validates end-to-end mutation flow between `DedicatedServer` (server) and
//! `NetworkedClient` (client) by passing `ServerInput`/`ServerOutput`/
//! `ClientInput`/`ClientOutput` directly.

use std::sync::Arc;

use factory_client::{ClientInput, ClientOutput, NetworkedClient};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::{ConstructionSpec, SegmentMutationBatch, StorageSpec, Universe};
use factory_protocol::mutation::{SegmentMutationRequest, SegmentOp};
use factory_server::{ClientHandle, ClientSyncState, DedicatedServer, ServerInput, ServerOutput};
use factory_types::{
    FactoryGeneration, RouterGeneration, SegmentId, SlotBankGeneration, SlotLimitConfigId,
    StorageGeneration, StorageId, StorageRef, WorldId,
};

// The spatial-specific wire variants were replaced by a generic
// addon-tagged envelope. Typed spatial payloads are rkyv-encoded into an
// opaque `AlignedVec` carried by generic `*Addon*` variants, tagged with
// `factory_drone::SPATIAL_ADDON_TAG`. These helpers re-establish the
// typed view at the test boundary without changing any wire bytes.
use factory_addon_types::{decode_addon_frame, encode_addon_frame};
use factory_drone::SPATIAL_ADDON_TAG;
use factory_drone_protocol::SpatialTick;

/// Item produced by the compile-test source factory.
const COMPILE_TEST_PRODUCT: factory_types::ItemType = 3;
/// Cycle length for the compile-test source. Long enough that the source stays
/// mid-cycle (never completes, so it never lapses readiness or fills the
/// storage) across the whole test window — compiled mode needs only mid-cycle,
/// not completions.
const COMPILE_TEST_CYCLE: u16 = 200;

/// Test sugar wrapper: forwards to
/// [`DedicatedServer::register_client_for_test`] so the integration
/// test crate shares the boot helper with the inline `mod tests` block.
fn register_client(
    server: &mut DedicatedServer,
    client: ClientHandle,
    worlds: &[WorldId],
) -> Vec<ServerOutput> {
    server.register_client_for_test(client, worlds)
}

/// A test harness that runs a server and multiple clients in-process.
#[allow(dead_code)]
struct TestHarness {
    server: DedicatedServer,
    clients: Vec<(ClientHandle, NetworkedClient)>,
    segment_id: SegmentId,
    cfg: SlotLimitConfigId,
    /// The world's first power node, created by `build_harness` (a passive
    /// generator hangs off it). Powered fixtures attach consumers here.
    power_node: factory_types::PowerNodeRef,
    next_request_id: u64,
}

impl TestHarness {
    /// Creates a harness with one server segment and N clients assigned
    /// to it, at the [`DEFAULT_MIN_APPLY_LATENCY`](factory_server::DEFAULT_MIN_APPLY_LATENCY)
    /// floor (the lead-time floor).
    fn new(num_clients: usize) -> Self {
        Self::with_min_apply_latency(num_clients, factory_server::DEFAULT_MIN_APPLY_LATENCY)
    }

    /// Same as [`Self::new`] but with an explicit construction-time
    /// floor on the server's `min_apply_latency`. Used by tests that
    /// need a multi-tick apply-latency window.
    fn with_min_apply_latency(num_clients: usize, min_apply_latency: factory_types::Ticks) -> Self {
        Self::build_harness(
            num_clients,
            min_apply_latency,
            |universe, world, cfg| {
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(universe, world)
            },
            |_, _, _| {},
        )
    }

    /// Like [`Self::with_min_apply_latency`] but seeds a **compile-eligible**
    /// segment — a mid-cycle-primeable unpowered source → roomy storage — in
    /// place of the bare storage. Used by the lockstep-compile
    /// test, which drives `SegmentOp::CompileSegment` / `DecompileSegment`
    /// across the wire and asserts both peers stay byte-identical while
    /// compiled.
    fn with_compilable_segment(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
    ) -> Self {
        Self::build_harness(
            num_clients,
            min_apply_latency,
            |universe, world, cfg| {
                SegmentBuilder::new()
                    .factory(FactoryBuilder::source(
                        COMPILE_TEST_PRODUCT,
                        1,
                        COMPILE_TEST_CYCLE,
                    ))
                    .storage(1000, cfg)
                    .connect_factory_to_storage(0, 0)
                    .build_for_world(universe, world)
            },
            |_, _, _| {},
        )
    }

    /// Like [`Self::with_compilable_segment`] but seeds a **storage-fed
    /// converter** (`storage0(RAW) → proc0(RAW→FIN) → storage1`, cycle 5) whose
    /// input reservoir can be emptied over the wire to force a
    /// `SourceInputDepleted` decompile — the fixture for the sticky-recompile
    /// self-heal lockstep test. `raw` seeds storage0.
    fn with_sticky_convertible_segment(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
        raw: u16,
    ) -> Self {
        const RAW: factory_types::ItemType = 20;
        const FIN: factory_types::ItemType = 23;
        Self::build_harness(
            num_clients,
            min_apply_latency,
            move |universe, world, cfg| {
                SegmentBuilder::new()
                    .factory(FactoryBuilder::processor(vec![(RAW, 1)], vec![(FIN, 1)], 5))
                    .storage_with_items(cfg, RAW, raw)
                    .storage(1000, cfg)
                    .connect_storage_to_factory(0, 0, 0)
                    .connect_factory_to_storage(0, 1)
                    .build_for_world(universe, world)
            },
            |_, _, _| {},
        )
    }

    /// Like [`Self::with_sticky_convertible_segment`] but the converter is a
    /// **power consumer** attached to the harness's built-in power node
    /// (whose passive generator amply covers the draw): the fixture for
    /// gate-vs-power-topology ordering tests — the segment is compile-eligible
    /// while powered and the consumer can be detached/re-attached over the
    /// wire.
    fn with_sticky_powered_convertible_segment(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
        raw: u16,
    ) -> Self {
        const RAW: factory_types::ItemType = 20;
        const FIN: factory_types::ItemType = 23;
        Self::build_harness(
            num_clients,
            min_apply_latency,
            move |universe, world, cfg| {
                // build_harness created the world's first (and only) power
                // node before this closure runs — its id is deterministic.
                let node =
                    factory_types::PowerNodeRef::new(world, factory_types::PowerNodeId::new(0));
                SegmentBuilder::new()
                    .factory(
                        FactoryBuilder::processor(vec![(RAW, 1)], vec![(FIN, 1)], 5)
                            .with_power_consumer(node, 100),
                    )
                    .storage_with_items(cfg, RAW, raw)
                    .storage(1000, cfg)
                    .connect_storage_to_factory(0, 0, 0)
                    .connect_factory_to_storage(0, 1)
                    .build_for_world(universe, world)
            },
            |_, _, _| {},
        )
    }

    /// Like [`Self::with_compilable_segment`] but seeds a **fluid**-touching
    /// compile-eligible segment: a closed loop of two pure-fluid converters
    /// (WATER → STEAM and STEAM → WATER, `P == C == 20` on both networks).
    /// Both converters *cycle* — a fluid-out converter drives its own cycle —
    /// so the demand the sustainability law counts is real (rejects the
    /// old single inert-sink shape whose demand never materialized). Both are
    /// isolated graph nodes that classify *intermediate* (D4), so the harness
    /// keeps its robustness property: no executed factories whose mid-cycle
    /// phase must align with the wire op's apply tick. Used by the
    /// lockstep-fluid-compile test to assert both peers stay byte-identical
    /// (fluid networks + buffers + delivery counter ride the `Segment`
    /// archive → `state_hash`) while compiled and across the wire-driven
    /// decompile rebase.
    fn with_compilable_fluid_segment(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
    ) -> Self {
        const WATER: factory_types::FluidType = 70;
        const STEAM: factory_types::FluidType = 71;
        Self::build_harness(
            num_clients,
            min_apply_latency,
            |universe, world, _cfg| {
                SegmentBuilder::new()
                    .factory(
                        // fid 0: WATER → STEAM at 100 mB / 5 ticks = 20 mB/tick.
                        FactoryBuilder::processor(vec![], vec![], 5)
                            .with_fluid_input(WATER, 100, 5000)
                            .with_fluid_output(STEAM, 100, 5000),
                    )
                    .factory(
                        // fid 1: STEAM → WATER, closing the loop at equal rate.
                        FactoryBuilder::processor(vec![], vec![], 5)
                            .with_fluid_input(STEAM, 100, 5000)
                            .with_fluid_output(WATER, 100, 5000),
                    )
                    .build_for_world(universe, world)
            },
            |universe, _world, seg_id| {
                // Both networks pre-filled to steady state: satisfaction hits
                // 1024 within the primed ticks, so the loop is compile-eligible
                // on any attached instant.
                let fid = |idx: u16| {
                    factory_types::FactoryRef::new(seg_id, factory_types::FactoryId::new(idx))
                };
                let (_water_node, water_net) = universe.add_fluid_node(seg_id).unwrap();
                universe.add_tank_capacity(water_net, 10_000).unwrap();
                universe.add_fluid_to_pool(water_net, 5_000).unwrap();
                universe
                    .attach_fluid_input_to_network(fid(0), 0, water_net)
                    .unwrap();
                universe
                    .attach_fluid_output_to_network(fid(1), 0, water_net)
                    .unwrap();

                let (_steam_node, steam_net) = universe.add_fluid_node(seg_id).unwrap();
                universe.add_tank_capacity(steam_net, 10_000).unwrap();
                universe.add_fluid_to_pool(steam_net, 5_000).unwrap();
                universe
                    .attach_fluid_input_to_network(fid(1), 0, steam_net)
                    .unwrap();
                universe
                    .attach_fluid_output_to_network(fid(0), 0, steam_net)
                    .unwrap();
            },
        )
    }

    /// Shared harness builder: sets up the universe (world + power node +
    /// passive generator + slot-limit config), seeds the segment via
    /// `make_segment`, runs `after_add` on the universe (post-`add_segment`,
    /// pre-server — e.g. fluid-network wiring that needs the segment id), then
    /// resync-joins `num_clients` byte-identical clients and asserts tick-0
    /// convergence.
    fn build_harness(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
        make_segment: impl FnOnce(
            &Universe,
            WorldId,
            SlotLimitConfigId,
        ) -> factory_core::world::segment::Segment,
        after_add: impl FnOnce(&mut Universe, WorldId, SegmentId),
    ) -> Self {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let power_node = factory_types::PowerNodeRef::new(
            world,
            universe.world_mut(world).unwrap().add_power_node(),
        );
        let _network = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = make_segment(&universe, world, cfg);
        let segment_id = universe.add_segment(world, segment).unwrap();
        // Post-add universe wiring (fluid networks etc.) applied on the
        // authoritative universe BEFORE clients resync-join, so the full setup
        // replicates byte-identically through the welcome/full-resync snapshot.
        after_add(&mut universe, world, segment_id);

        let mut server = DedicatedServer::with_min_apply_latency(universe, min_apply_latency);

        // Build each client through the real welcome + full-resync handshake
        // (`join_client_via_snapshot`: register → resync at tick 0 → ack), so
        // it is BYTE-IDENTICAL to the server — the full core (power nodes,
        // generator, config registry, segment) plus the seeded per-segment
        // spatial state. A hand-rolled `new_standalone` +
        // `insert_segment` client mirrors only a subset (it misses the power/
        // generator/config state), so its `state_hash` silently diverges from
        // the server until the first `CHECKSUM_INTERVAL_TICKS` (32) checksum —
        // a test running <32 ticks passes on false confidence. Resync-built
        // clients converge from tick 0, asserted by `assert_clients_converged`
        // here and after every `tick`. (Explicitly-divergent fixtures that
        // test desync detection itself should build clients by hand instead.)
        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);
            let client = join_client_via_snapshot(&mut server, handle, segment_id);
            clients.push((handle, client));
        }

        let harness = Self {
            server,
            clients,
            segment_id,
            cfg,
            power_node,
            next_request_id: 0,
        };
        // Tick-0 byte-identity guard: the server's per-world *spatial* checksum
        // must already
        // cover the segment the resync seeded into the client, even though
        // the segment was added core-only (`universe.add_segment`) and the
        // server's `segment_spatial` entry is not materialized until the
        // first tick's reconcile. Fails loudly if a future change reintroduces
        // a non-byte-identical join.
        harness.assert_clients_converged("tick 0 (post-resync)");
        harness
    }

    /// Asserts every client is BYTE-IDENTICAL to the server (combined
    /// determinism `state_hash` + per-world core/spatial checksums, via
    /// [`assert_server_client_converged`]). Resync-built clients (see the
    /// constructor) converge from tick 0, so this runs unconditionally as the
    /// harness's standing invariant: a desynced client fails here,
    /// not silently at the tick-32 checksum interval.
    fn assert_clients_converged(&self, label: &str) {
        let world = factory_types::WorldId(0);
        for (handle, client) in &self.clients {
            assert_server_client_converged(
                &self.server,
                client,
                world,
                &format!("{label} (client {handle:?})"),
            );
        }
    }

    /// Run one tick: server force_tick → dispatch outputs to all clients → forward acks.
    fn tick(&mut self) {
        let server_outputs = self.server.force_tick();
        let client_outputs = self.dispatch_server_outputs(&server_outputs);
        self.forward_client_acks(&client_outputs);
        // Byte-identity is the harness's standing invariant: every
        // client tracks the server's state_hash exactly, every tick. A
        // regression that desyncs a client fails here, on the offending tick,
        // instead of silently surviving until the tick-32 checksum interval.
        self.assert_clients_converged("after tick");
    }

    /// Like [`Self::tick`] but returns every client's per-tick
    /// [`ClientOutput`] (flattened across clients). The convergence invariant
    /// still holds. Used by the (T7) test to observe the pushed
    /// `ClientOutput::SegmentDecompiled` the client emits from its mirror tick.
    fn tick_returning_client_outputs(&mut self) -> Vec<ClientOutput> {
        let server_outputs = self.server.force_tick();
        let client_outputs = self.dispatch_server_outputs(&server_outputs);
        self.forward_client_acks(&client_outputs);
        self.assert_clients_converged("after tick");
        client_outputs
            .into_iter()
            .flat_map(|(_, outs)| outs)
            .collect()
    }

    /// Whether the server's copy of the harness segment is compiled.
    fn server_segment_compiled(&self) -> bool {
        self.server
            .universe()
            .segment(self.segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled()
    }

    /// Whether client `client_index`'s mirror of the harness segment is
    /// compiled.
    fn client_segment_compiled(&self, client_index: usize) -> bool {
        self.clients[client_index]
            .1
            .world(factory_types::WorldId(0))
            .unwrap()
            .segment(self.segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .is_compiled()
    }

    /// Submit a mutation from a client to the server, dispatch server responses.
    fn submit_mutation(&mut self, client_index: usize, ops: Vec<SegmentOp>) -> u64 {
        let (handle, _) = self.clients[client_index];
        let request_id = self.next_request_id;
        self.next_request_id += 1;

        let request = SegmentMutationRequest {
            request_id,
            segment_id: self.segment_id,
            operations: ops,
        };

        let outputs = self.server.process(ServerInput::ClientMutation {
            client: handle,
            request,
        });
        self.dispatch_server_outputs(&outputs);

        request_id
    }

    /// Power-topology sibling of [`Self::submit_mutation`]: submits a
    /// world-scoped [`WorldMutationRequest`] whose ops all target the
    /// harness world, and dispatches the resulting broadcasts to the
    /// clients (the scheduled entry must reach every mirror or the apply
    /// tick desyncs).
    fn submit_power_topology(
        &mut self,
        client_index: usize,
        ops: Vec<factory_core::world::power_wire_ops::PowerTopologyOp>,
    ) -> u64 {
        use factory_protocol::power_topology::{WorldMutationRequest, WorldOp};

        let (handle, _) = self.clients[client_index];
        let request_id = self.next_request_id;
        self.next_request_id += 1;

        let request = WorldMutationRequest {
            request_id,
            world_id: self.power_node.world,
            ops: ops.into_iter().map(WorldOp::PowerTopology).collect(),
        };
        let outputs = self.server.process(ServerInput::ClientPowerTopology {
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
                    segment_mutations_applied,
                    world_mutations_applied: _,
                    world_checksums,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveTick {
                            tick: *tick,
                            segment_mutations_applied: segment_mutations_applied.clone(),
                            world_mutations_applied: Arc::from([]),
                            world_checksums: world_checksums.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                // Drone outputs ride the
                // paired `SendAddonTick` (emitted by the server
                // immediately before its `SendTick`); deliver it the
                // same way so drone behavior still reaches the client.
                ServerOutput::SendAddonTick {
                    client,
                    tag,
                    payload,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveAddonTick {
                            tag: *tag,
                            payload: payload.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::BroadcastSegmentMutationScheduled {
                    recipients,
                    scheduled,
                } => {
                    // Only deliver to recipients in the broadcast filter
                    // — the wire shape pre-filters per-client
                    // by world ownership; embedders honor the list
                    // verbatim (the `recipients` slice is the
                    // per-world fan-out consistency invariant in action).
                    for (handle, client) in &mut self.clients {
                        if !recipients.contains(handle) {
                            continue;
                        }
                        let co = client.process(ClientInput::ReceiveSegmentMutationScheduled(
                            scheduled.clone(),
                        ));
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::BroadcastWorldMutationScheduled {
                    recipients,
                    scheduled,
                } => {
                    for (handle, client) in &mut self.clients {
                        if !recipients.contains(handle) {
                            continue;
                        }
                        let co = client.process(ClientInput::ReceiveWorldMutationScheduled(
                            scheduled.clone(),
                        ));
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::RejectMutation { client, rejection } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveSegmentMutationRejected(
                            rejection.clone(),
                        ));
                        all_client_outputs.push((*handle, co));
                    }
                }
                // Resync stream variants.
                ServerOutput::SendUniverseContext { client, context } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveUniverseContext {
                            context: context.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::SendAddonUniverseCtx {
                    client,
                    tag,
                    payload,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveAddonUniverseContext {
                            tag: *tag,
                            payload: (**payload).clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::SendWorldSnapshot { client, bundle } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveWorldSnapshot {
                            bundle: bundle.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::SendAddonWorldSnapshot {
                    client,
                    tag,
                    world,
                    payload,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveAddonWorldSnapshot {
                            tag: *tag,
                            world: *world,
                            payload: payload.clone(),
                        });
                        all_client_outputs.push((*handle, co));
                    }
                }
                ServerOutput::ResyncComplete {
                    client,
                    at_tick,
                    worlds,
                    assigned_worlds,
                    kind,
                } => {
                    if let Some((handle, c)) = self.clients.iter_mut().find(|(h, _)| h == client) {
                        let co = c.process(ClientInput::ReceiveResyncComplete {
                            at_tick: *at_tick,
                            worlds: worlds.clone(),
                            assigned_worlds: assigned_worlds.clone(),
                            kind: *kind,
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
        client
            .world(factory_types::WorldId(0))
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
        vec![SegmentOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );

    // min_apply_latency floor is 3: submitted at tick 0, apply_at_tick = 3,
    // so the mutation applies on the 3rd tick. Ticks 1 and 2 are lead-in —
    // nothing applied yet on either side.
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 1: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 1: not applied yet");
    assert_eq!(h.client_storage_count(1), 1, "tick 1: not applied yet");
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 2: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 2: not applied yet");
    assert_eq!(h.client_storage_count(1), 1, "tick 2: not applied yet");

    // Tick 3 (apply_at_tick): mutation applied on server and distributed
    // to clients.
    h.tick();
    assert_eq!(h.server_storage_count(), 2);

    // Clients should also have applied the mutation (via scheduled_mutations)
    assert_eq!(h.client_storage_count(0), 2);
    assert_eq!(h.client_storage_count(1), 2);
}

/// the client/server arm of the lockstep compile trigger. This
/// is *the* reason compiled mode needed a wire op: before it, only one peer
/// could compile (test-only), silently diverging the hashed frozen SoA. Here
/// the player-initiated `SegmentOp::CompileSegment` rides the wire as a normal
/// scheduled op, so server and client flip at the *same* apply tick and stay
/// byte-identical — the harness's standing `assert_clients_converged`
/// (state_hash + per-world checksums) fires every tick, including the compiled
/// ones. A wire `DecompileSegment` then reverts both peers identically, with
/// the client observing the pushed `ClientOutput::SegmentDecompiled`.
#[test]
fn compiled_segment_wire_op_keeps_peers_in_lockstep() {
    use factory_core::world::DecompileReason;

    let mut h = TestHarness::with_compilable_segment(1, 3);
    let segment_id = h.segment_id;

    // Prime the source off tick-0 (un-primed factories are ineligible). Each
    // `tick` asserts server↔client convergence.
    for _ in 0..4 {
        h.tick();
    }
    assert!(!h.server_segment_compiled());
    assert!(!h.client_segment_compiled(0));

    // Compile via the wire op. Applies `min_apply_latency` (3) ticks later on
    // BOTH peers at once. Convergence is asserted every tick through the apply
    // window and beyond — including the compiled ticks (the load-bearing
    // assertion: the frozen SoA both peers run stays byte-identical).
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: false }]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(
        h.server_segment_compiled(),
        "server compiled the segment at the wire op's apply tick"
    );
    assert!(
        h.client_segment_compiled(0),
        "client compiled its mirror at the same apply tick (lockstep)"
    );

    // Run a stretch of ticks WHILE compiled. Both peers execute `run_compiled`
    // in lockstep; `assert_clients_converged` (inside `tick`) fires each tick,
    // so any per-tick compiled-execution divergence between server and client
    // surfaces immediately.
    for _ in 0..8 {
        h.tick();
        assert!(h.server_segment_compiled() && h.client_segment_compiled(0));
    }

    // Decompile via the wire op; capture the client's pushed decompile event.
    h.submit_mutation(0, vec![SegmentOp::DecompileSegment]);
    let mut saw_client_decompiled = false;
    for _ in 0..5 {
        for out in h.tick_returning_client_outputs() {
            if let ClientOutput::SegmentDecompiled { segment, reason } = out
                && segment == segment_id
                && reason == DecompileReason::UserRequested
            {
                saw_client_decompiled = true;
            }
        }
    }
    assert!(
        saw_client_decompiled,
        "client must observe the pushed SegmentDecompiled(UserRequested) from its mirror tick"
    );
    assert!(
        !h.server_segment_compiled(),
        "server decompiled at the wire op's apply tick"
    );
    assert!(
        !h.client_segment_compiled(0),
        "client decompiled its mirror at the same apply tick (lockstep)"
    );
}

/// Sticky intent replicates in lockstep and the client observes the compile
/// event. A `CompileSegment { sticky: true }` arms both peers' hashed
/// `compile_intent` (the standing convergence assert in `tick` proves it — a
/// desync would fire), the networked client surfaces
/// `ClientOutput::SegmentCompiled { UserRequested }`, and a later
/// `DecompileSegment` clears intent on both peers.
#[test]
fn sticky_intent_replicates_and_client_observes_compile_event() {
    use factory_core::world::CompileTrigger;

    let mut h = TestHarness::with_compilable_segment(1, 3);
    let segment_id = h.segment_id;
    for _ in 0..4 {
        h.tick();
    }

    // Arm sticky via the wire op; capture the client's pushed compile event.
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: true }]);
    let mut saw_client_compiled = false;
    for _ in 0..5 {
        for out in h.tick_returning_client_outputs() {
            if let ClientOutput::SegmentCompiled { segment, trigger } = out
                && segment == segment_id
                && trigger == CompileTrigger::UserRequested
            {
                saw_client_compiled = true;
            }
        }
    }
    assert!(
        saw_client_compiled,
        "client must observe the pushed SegmentCompiled(UserRequested)"
    );
    assert!(h.server_segment_compiled() && h.client_segment_compiled(0));
    assert_eq!(
        h.server
            .universe()
            .segment_compile_intent(segment_id)
            .unwrap(),
        factory_core::world::CompileIntent::Sticky,
        "the sticky intent must apply on the server"
    );

    // Opt out via the wire op — intent clears on both peers (convergence
    // asserted each tick).
    h.submit_mutation(0, vec![SegmentOp::DecompileSegment]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(!h.server_segment_compiled() && !h.client_segment_compiled(0));
    assert_eq!(
        h.server
            .universe()
            .segment_compile_intent(segment_id)
            .unwrap(),
        factory_core::world::CompileIntent::OneShot,
        "a wire decompile must clear the standing intent on the server"
    );
}

/// Full sticky self-heal in client↔server lockstep: a sticky converter is
/// compiled, its reservoir emptied over the wire to force a runtime decompile,
/// replenished, and the sticky attempt pass — which runs at the pinned pre-tick
/// position on BOTH peers — recompiles it. The standing per-tick convergence
/// assert (`state_hash` + per-world checksums) fires through the whole cycle,
/// and the client observes both the `SegmentDecompiled` and the
/// `SegmentCompiled { StickyRecompile }` events.
#[test]
fn sticky_recompile_stays_in_lockstep() {
    use factory_core::world::{CompileTrigger, DecompileReason, StorageIdRef};

    // Reservoir large enough to survive priming + the compile-apply window.
    let mut h = TestHarness::with_sticky_convertible_segment(1, 3, 200);
    let segment_id = h.segment_id;

    // Prime to a mid-cycle phase whose compile-apply tick (submit + 3) avoids a
    // cycle-5 completion boundary, then arm sticky.
    for _ in 0..8 {
        h.tick();
    }
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: true }]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(
        h.server_segment_compiled() && h.client_segment_compiled(0),
        "the sticky converter must compile in lockstep"
    );

    // Empty the reservoir over the wire → the next completer aborts
    // SourceInputDepleted on both peers.
    h.submit_mutation(
        0,
        vec![SegmentOp::StoragePull {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            max_stacks: 1000,
            stack_size: 200,
        }],
    );
    let mut saw_client_decompiled = false;
    for _ in 0..12 {
        for out in h.tick_returning_client_outputs() {
            if let ClientOutput::SegmentDecompiled { segment, reason } = out
                && segment == segment_id
                && matches!(reason, DecompileReason::SourceInputDepleted { .. })
            {
                saw_client_decompiled = true;
            }
        }
    }
    assert!(
        saw_client_decompiled,
        "client must observe the SourceInputDepleted decompile"
    );
    assert!(!h.server_segment_compiled() && !h.client_segment_compiled(0));

    // Replenish over the wire; the sticky attempt pass then recompiles at the
    // next cadence tick, in lockstep, on both peers.
    h.submit_mutation(
        0,
        vec![SegmentOp::StoragePushStacks {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            stacks: vec![factory_core::logistics::Stack::new(20, 1000)],
        }],
    );
    let mut saw_client_recompiled = false;
    for _ in 0..(2 * factory_core::world::STICKY_RECOMPILE_INTERVAL_TICKS as usize + 8) {
        for out in h.tick_returning_client_outputs() {
            if let ClientOutput::SegmentCompiled { segment, trigger } = out
                && segment == segment_id
                && trigger == CompileTrigger::StickyRecompile
            {
                saw_client_recompiled = true;
            }
        }
        if saw_client_recompiled {
            break;
        }
    }
    assert!(
        saw_client_recompiled,
        "client must observe the sticky self-heal (StickyRecompile)"
    );
    assert!(
        h.server_segment_compiled() && h.client_segment_compiled(0),
        "both peers must be recompiled in lockstep after the self-heal"
    );
}

/// The sticky attempt pass runs strictly AFTER the power-topology drain — the
/// pinned post-all-drains position. A power-topology op applying on the very
/// cadence tick where a decompiled sticky segment recompiles must land on the
/// still-INTERPRETED segment: no power-topology decompile hook fires, and the
/// gate's compile then validates post-op state and survives (a detach syncs
/// the factory to unpowered-and-unconstrained, so the recompile is the
/// legitimate outcome — pinned empirically). With the pass misplaced before
/// the power-topology drain, the gate would compile FIRST and the drained op
/// would then trip the hook on the just-compiled segment — an unsuppressed
/// `SegmentDecompiled(PowerTopologyChanged)` following the compile, leaving
/// the segment interpreted at end-of-tick. Oracle: exactly one
/// `SegmentCompiled { StickyRecompile }`, zero `SegmentDecompiled`, compiled
/// at end-of-tick and stable after. The harness's standing per-tick
/// convergence assert covers lockstep throughout.
#[test]
fn sticky_gate_runs_after_same_tick_power_topology_drain() {
    use factory_core::world::power_wire_ops::PowerTopologyOp;
    use factory_core::world::{CompileIntent, CompileTrigger, StorageIdRef};
    use factory_types::{FactoryRef, PoweredEntityId};

    let mut h = TestHarness::with_sticky_powered_convertible_segment(1, 3, 200);
    let segment_id = h.segment_id;
    let factory_ref = FactoryRef::new(segment_id, factory_types::FactoryId::new(0));

    // Prime, arm sticky, and verify the powered converter compiles.
    for _ in 0..8 {
        h.tick();
    }
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: true }]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(
        h.server_segment_compiled() && h.client_segment_compiled(0),
        "the powered sticky converter must compile in lockstep"
    );

    // Transient decompile: drain the reservoir over the wire so the next
    // completer aborts SourceInputDepleted. Intent survives (sim-internal
    // decompile never clears it).
    h.submit_mutation(
        0,
        vec![SegmentOp::StoragePull {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            max_stacks: 1000,
            stack_size: 200,
        }],
    );
    for _ in 0..12 {
        h.tick();
    }
    assert!(!h.server_segment_compiled() && !h.client_segment_compiled(0));
    assert_eq!(
        h.server
            .universe()
            .segment_compile_intent(segment_id)
            .unwrap(),
        CompileIntent::Sticky,
    );

    // Choreograph the collision: pick the next cadence tick T with enough
    // lead to schedule both wire ops (min_apply_latency = 3; a scheduled op
    // accepted at tick A applies at A + 3). The replenish applies at T - 1
    // (the segment becomes eligible + pre-check-passing), the detach applies
    // AT T — the same tick the gate first re-attempts.
    let interval = factory_core::world::STICKY_RECOMPILE_INTERVAL_TICKS;
    let stagger = (segment_id.idx() as factory_types::Ticks) % interval;
    let now = h.server.current_tick();
    let mut t = (now / interval) * interval + stagger;
    while t < now + 6 {
        t += interval;
    }
    while h.server.current_tick() < t - 4 {
        h.tick();
    }
    h.submit_mutation(
        0,
        vec![SegmentOp::StoragePushStacks {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            stacks: vec![factory_core::logistics::Stack::new(20, 1000)],
        }],
    );
    h.tick();
    h.tick(); // accepted at t - 2: applies in the SAME pass as the cadence hit.
    h.submit_power_topology(
        0,
        vec![PowerTopologyOp::DetachFromPower {
            entity: PoweredEntityId::Factory(factory_ref),
        }],
    );

    // Through T plus a stability window: the drain must beat the gate, so the
    // op lands on the interpreted segment (no hook) and the gate's compile
    // survives. A misplaced gate produces the compile FOLLOWED by an
    // unsuppressed PowerTopologyChanged decompile — the collector below
    // catches both signatures.
    let mut compile_events = 0usize;
    let mut decompile_events = 0usize;
    for _ in 0..(interval as usize + 8) {
        let outs = h.tick_returning_client_outputs();
        assert_eq!(
            h.server_segment_compiled(),
            h.client_segment_compiled(0),
            "peers must agree on compiled state every tick (a disagreement here \
             means one peer's gate ran on the other side of the power drain)"
        );
        for out in outs {
            match out {
                ClientOutput::SegmentCompiled { segment, trigger } if segment == segment_id => {
                    assert_eq!(trigger, CompileTrigger::StickyRecompile);
                    compile_events += 1;
                }
                ClientOutput::SegmentDecompiled { segment, .. } if segment == segment_id => {
                    decompile_events += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(
        compile_events, 1,
        "exactly one sticky recompile must land on the collision tick"
    );
    assert_eq!(
        decompile_events, 0,
        "no decompile may follow — a PowerTopologyChanged pair here means the \
         gate compiled BEFORE the power-topology drain applied the detach"
    );
    assert!(
        h.server_segment_compiled() && h.client_segment_compiled(0),
        "the post-drain recompile must survive on both peers"
    );
}

/// the fluid arm of the lockstep compile trigger. A fluid-touching
/// segment (a source-funded WATER converter) is compiled and decompiled via the
/// wire ops, exactly like `compiled_segment_wire_op_keeps_peers_in_lockstep`,
/// but now the frozen SoA that both peers must keep byte-identical includes the
/// fluid networks, the fluid buffer rows, and the lazily-committed delivery
/// counter. The load-bearing assertion is the harness's standing
/// `assert_clients_converged` (state_hash + per-world checksums), which fires
/// every tick — through the compiled window (fluid frozen on both peers) and
/// across the wire-driven decompile (the `rebase_across_freeze` runs
/// identically on server and client, so the counter stays in lockstep).
#[test]
fn compiled_fluid_segment_wire_op_keeps_peers_in_lockstep() {
    use factory_core::world::DecompileReason;

    let mut h = TestHarness::with_compilable_fluid_segment(1, 3);
    let segment_id = h.segment_id;

    // Prime so the WATER network reaches full satisfaction (the converter is an
    // attached, source-funded intermediate). Each `tick` asserts convergence.
    for _ in 0..4 {
        h.tick();
    }
    assert!(!h.server_segment_compiled());
    assert!(!h.client_segment_compiled(0));

    // Compile via the wire op. Applies `min_apply_latency` (3) ticks later on
    // BOTH peers at once. Convergence is asserted every tick through the apply
    // window and beyond — including the compiled ticks (the load-bearing check:
    // the frozen fluid SoA both peers run stays byte-identical).
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: false }]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(
        h.server_segment_compiled() && h.client_segment_compiled(0),
        "both peers compiled the fluid segment at the wire op's apply tick"
    );

    // Run a stretch WHILE compiled — the fluid tick is frozen on both peers.
    for _ in 0..8 {
        h.tick();
        assert!(h.server_segment_compiled() && h.client_segment_compiled(0));
    }

    // Decompile via the wire op; the counter rebase runs identically on both.
    h.submit_mutation(0, vec![SegmentOp::DecompileSegment]);
    let mut saw_client_decompiled = false;
    for _ in 0..5 {
        for out in h.tick_returning_client_outputs() {
            if let ClientOutput::SegmentDecompiled { segment, reason } = out
                && segment == segment_id
                && reason == DecompileReason::UserRequested
            {
                saw_client_decompiled = true;
            }
        }
    }
    assert!(
        saw_client_decompiled,
        "client must observe the pushed SegmentDecompiled(UserRequested) from its mirror tick"
    );
    assert!(
        !h.server_segment_compiled() && !h.client_segment_compiled(0),
        "both peers decompiled the fluid segment at the wire op's apply tick"
    );

    // A stretch of post-decompile interpreted ticks — the rebased counter keeps
    // both peers byte-identical (asserted by `tick`).
    for _ in 0..6 {
        h.tick();
    }
}

/// Regression (review): a dedicated server must DRAIN its per-segment
/// decompile logs every tick, not leak them. The server is authoritative but
/// has no local client, so it emits no `SegmentDecompiled` event — yet
/// `Segment::decompile` still pushes a reason onto the per-segment log every
/// time a compiled segment reverts. Without a drain on the dedicated-server
/// tick entry the log grows unbounded for the server's whole uptime. This
/// asserts the log is empty after a compile→decompile cycle (it would still
/// hold the undrained `UserRequested` reason without the fix).
#[test]
fn dedicated_server_drains_decompile_log() {
    let mut h = TestHarness::with_compilable_segment(1, 3);
    let segment_id = h.segment_id;

    for _ in 0..4 {
        h.tick();
    }
    h.submit_mutation(0, vec![SegmentOp::CompileSegment { sticky: false }]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(h.server_segment_compiled());

    h.submit_mutation(0, vec![SegmentOp::DecompileSegment]);
    for _ in 0..5 {
        h.tick();
    }
    assert!(
        !h.server_segment_compiled(),
        "the wire DecompileSegment must have reverted the server's segment"
    );

    // The decompile pushed a `UserRequested` reason onto the segment's log
    // during the apply tick; the dedicated-server tick entry must have drained
    // it (it would otherwise sit here and accumulate for the server's uptime).
    let log_len = h
        .server
        .universe()
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .decompile_events()
        .len();
    assert_eq!(
        log_len, 0,
        "dedicated server must drain its decompile log each tick (found {log_len} undrained)"
    );
}

#[test]
fn invalid_mutation_rejected_no_state_change() {
    let mut h = TestHarness::new(1);

    // Submit mutation for a segment client isn't assigned to
    let (handle, _) = h.clients[0];
    let fake_segment = SegmentId::new(99, 0);
    let request = SegmentMutationRequest {
        request_id: 0,
        segment_id: fake_segment,
        operations: vec![SegmentOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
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
        vec![SegmentOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );
    h.submit_mutation(
        1,
        vec![SegmentOp::AddStorage {
            spec: StorageSpec::new(500, h.cfg),
        }],
    );

    // min_apply_latency floor is 3: both mutations apply on the 3rd tick.
    // Ticks 1 and 2 are lead-in — the count stays at the original 1.
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 1: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 1: not applied yet");
    assert_eq!(h.client_storage_count(1), 1, "tick 1: not applied yet");
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 2: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 2: not applied yet");
    assert_eq!(h.client_storage_count(1), 1, "tick 2: not applied yet");

    // Tick 3 (apply_at_tick) applies both mutations.
    h.tick();

    // All three instances should agree: 1 original + 2 added = 3
    assert_eq!(h.server_storage_count(), 3);
    assert_eq!(h.client_storage_count(0), 3);
    assert_eq!(h.client_storage_count(1), 3);
}

#[test]
fn custom_delay_applies_at_correct_tick() {
    // 3-tick apply-latency floor — construction-only.
    let mut h = TestHarness::with_min_apply_latency(1, 3);

    h.submit_mutation(
        0,
        vec![SegmentOp::AddStorage {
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
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, h.cfg),
            }],
        );
    }

    // min_apply_latency floor is 3: all three mutations apply on the 3rd
    // tick. Ticks 1 and 2 are lead-in — the count stays at the original 1.
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 1: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 1: not applied yet");
    h.tick();
    assert_eq!(h.server_storage_count(), 1, "tick 2: not applied yet");
    assert_eq!(h.client_storage_count(0), 1, "tick 2: not applied yet");

    // Tick 3 (apply_at_tick): 1 original + 3 added = 4
    h.tick();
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
                vec![SegmentOp::AddStorage {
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
// Universe Snapshot Initial Sync Tests
// =============================================================================

/// Helper to create a server with a production chain that produces items.
fn setup_production_server() -> (DedicatedServer, SegmentId, SlotLimitConfigId) {
    setup_production_server_with_floor(factory_server::DEFAULT_MIN_APPLY_LATENCY)
}

fn setup_production_server_with_floor(
    min_apply_latency: factory_types::Ticks,
) -> (DedicatedServer, SegmentId, SlotLimitConfigId) {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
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
        .build_for_world(&universe, world);
    let segment_id = universe.add_segment(world, segment).unwrap();

    let server = DedicatedServer::with_min_apply_latency(universe, min_apply_latency);
    (server, segment_id, cfg)
}

/// Helper to join a client via universe snapshot.
fn join_client_via_snapshot(
    server: &mut DedicatedServer,
    client_handle: ClientHandle,
    _segment_id: SegmentId,
) -> NetworkedClient {
    let mut outputs = register_client(server, client_handle, &[factory_types::WorldId(0)]);
    // Snapshot ship is on-demand. Trigger it explicitly so
    // this helper still hands the client a fully-rehydrated universe.
    outputs.extend(server.process(ServerInput::ClientRequestResync {
        client: client_handle,
        at_tick: 0,
        local_checksum: None,
        world_subset: None,
    }));
    // The resync put the client into AwaitingResync. Ack the
    // current tick so subsequent test expectations of a Healthy
    // client (e.g. `client_request_resync_emits_snapshot` itself)
    // start from a fully-delivered state (welcome + snapshot
    // delivered = no AwaitingResync intermediate).
    let current = server.current_tick();
    let _ = server.process(ServerInput::ClientTickAck {
        client: client_handle,
        tick: current,
    });

    let mut client = NetworkedClient::new();

    // Process all server outputs (welcome + per-world ack + snapshot)
    for output in &outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_worlds,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_worlds: assigned_worlds.clone(),
                    initial_tick: *initial_tick,
                });
            }
            ServerOutput::SendWorldSubscribed { ack, .. } => {
                client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
            }
            // Resync stream: context + per-world bundles +
            // terminator. The client's process() applies each in
            // sequence; ResyncComplete drains any buffered inputs.
            ServerOutput::SendUniverseContext { context, .. } => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { bundle, .. } => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                tag,
                world,
                payload,
                ..
            } => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                at_tick,
                worlds,
                assigned_worlds,
                ..
            } => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: factory_protocol::ResyncKind::Full,
                });
            }
            _ => {}
        }
    }

    client
}

#[test]
fn partial_subscriber_state_hash_matches_on_subscribed_world() {
    // A client
    // subscribed to a strict subset of the universe's worlds must
    // stay in lockstep with the server's slice of THAT subset. The
    // per-world state_hash is the determinism oracle; this test
    // exercises the steady-state path (no mutation traffic) to
    // pin the resync stream's per-world correctness.
    let mut universe = Universe::new();
    let world_a = universe.add_world(factory_spatial::WorldCoords::new(0, 0, 0));
    let world_b = universe.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
    let world_c = universe.add_world(factory_spatial::WorldCoords::new(2, 0, 0));
    // One empty segment per world so the worlds have non-trivial
    // segment_ids_cache state to mirror.
    let _seg_a = universe
        .add_segment(
            world_a,
            SegmentBuilder::new().build_for_world(&universe, world_a),
        )
        .unwrap();
    let _seg_b = universe
        .add_segment(
            world_b,
            SegmentBuilder::new().build_for_world(&universe, world_b),
        )
        .unwrap();
    let _seg_c = universe
        .add_segment(
            world_c,
            SegmentBuilder::new().build_for_world(&universe, world_c),
        )
        .unwrap();

    let mut server = DedicatedServer::new(universe);
    let client_handle = ClientHandle(1);
    // Subscribe to world A only.
    let connect_outputs = register_client(&mut server, client_handle, &[world_a]);

    // Build a client and dispatch welcome + universe-context + ack.
    let mut client = NetworkedClient::new();
    for output in &connect_outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_worlds,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_worlds: assigned_worlds.clone(),
                    initial_tick: *initial_tick,
                });
            }
            ServerOutput::SendUniverseContext { context, .. } => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSubscribed { ack, .. } => {
                client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
            }
            _ => {}
        }
    }

    // Subscribe-driven resync kicks in. Run the resync stream
    // (server emits a partial resync covering world A only).
    let resync_outputs = server.process(ServerInput::ClientRequestResync {
        client: client_handle,
        at_tick: 0,
        local_checksum: None,
        world_subset: Some(vec![world_a]),
    });
    for output in &resync_outputs {
        match output {
            ServerOutput::SendUniverseContext { context, .. } => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { bundle, .. } => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                tag,
                world,
                payload,
                ..
            } => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                at_tick,
                worlds,
                assigned_worlds,
                ..
            } => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: factory_protocol::ResyncKind::Full,
                });
            }
            _ => {}
        }
    }
    let _ = server.process(ServerInput::ClientTickAck {
        client: client_handle,
        tick: server.current_tick(),
    });

    // Steady-state hash check: every tick over 20 ticks, the
    // subscribed world's hash must match.
    for tick_idx in 0..20 {
        let _ = server.force_tick();
        // Process the resulting SendTick on the client side so the
        // local universe advances in lockstep.
        // (Simplified: just call client.tick() to advance the local
        // universe by one tick. The real wire path would forward
        // ServerTick; either way the universe advances.)
        let _ = client.tick();

        let server_hash = server.universe().world_state_hash(world_a).unwrap();
        let client_hash = client.universe().world_state_hash(world_a).unwrap();
        assert_eq!(
            client_hash, server_hash,
            "tick {tick_idx}: world A state_hash diverged (client={client_hash:016x}, \
             server={server_hash:016x})",
        );

        // The client must not have B or C's slice. Either the world
        // is missing locally, or the hash reflects the empty
        // placeholder coords baseline (different from server's full
        // state). Verify by checking the client never has the
        // server's B/C hash.
        let server_b_hash = server.universe().world_state_hash(world_b).unwrap();
        let server_c_hash = server.universe().world_state_hash(world_c).unwrap();
        if let Some(client_b_hash) = client.universe().world_state_hash(world_b) {
            assert_ne!(
                client_b_hash, server_b_hash,
                "subscribed-to-A client should not have B's authoritative state",
            );
        }
        if let Some(client_c_hash) = client.universe().world_state_hash(world_c) {
            assert_ne!(
                client_c_hash, server_c_hash,
                "subscribed-to-A client should not have C's authoritative state",
            );
        }
    }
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
        .world(factory_types::WorldId(0))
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
        .world(factory_types::WorldId(0))
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let client_b_items = client_b
        .world(factory_types::WorldId(0))
        .unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();

    assert_eq!(client_a_items, server_items);
    assert_eq!(client_b_items, server_items);
}

#[test]
fn snapshot_includes_pending_mutations() {
    let (mut server, segment_id, cfg) = setup_production_server_with_floor(5);

    // Set a 5-tick apply-latency floor

    // Client A joins
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Submit a mutation (will be scheduled for tick 0 + 5 = 5)
    let request = SegmentMutationRequest {
        request_id: 42,
        segment_id,
        operations: vec![SegmentOp::AddStorage {
            spec: StorageSpec::new(500, cfg),
        }],
    };
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request,
    });
    // Dispatch broadcast to client A
    for output in &outputs {
        if let ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } = output {
            client_a.process(ClientInput::ReceiveSegmentMutationScheduled(
                scheduled.clone(),
            ));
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
    let world_b = factory_types::WorldId(0);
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
            .world(factory_types::WorldId(0))
            .unwrap()
            .storage_count(segment_id)
            .unwrap(),
        2
    );
    assert_eq!(
        client_b
            .world(factory_types::WorldId(0))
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
/// With the default `min_apply_latency` floor of 3, power-topology applies
/// three ticks after submission (matching the segment mutation floor).
/// This test exercises the still-pending window: submit the request, have
/// the late client join the universe *before* the apply tick fires, and
/// verify the snapshot carries the scheduled request.
#[test]
fn snapshot_includes_pending_power_topology() {
    use factory_protocol::power_topology::{PowerNodeIdRef, PowerTopologyOp, WorldMutationRequest};

    let (mut server, segment_id, _cfg) = setup_production_server();

    // Client A joins.
    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Submit a power-topology request (apply_at_tick = current + 1).
    let request = WorldMutationRequest {
        request_id: 77,
        world_id: factory_types::WorldId(0),
        ops: factory_protocol::world_ops![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ],
    };
    let outputs = server.process(ServerInput::ClientPowerTopology {
        client: handle_a,
        request,
    });
    for output in &outputs {
        if let ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } = output {
            client_a.process(ClientInput::ReceiveWorldMutationScheduled(
                scheduled.clone(),
            ));
        }
    }

    // Client B joins BEFORE the next tick fires — the request is still
    // in `pending_world_mutations`. Its snapshot must rehydrate the
    // scheduled request so client B applies it at the same tick as A.
    let handle_b = ClientHandle(2);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    let world_b = factory_types::WorldId(0);
    assert_eq!(
        client_b
            .world_mut(world_b)
            .unwrap()
            .mutations()
            .scheduled_power_topology_count(),
        1,
        "client B's snapshot should have rehydrated the pending power-topology request",
    );

    // min_apply_latency floor is 3: the power-topology request was submitted
    // at tick 0, so apply_at_tick = 3 and it applies on the 3rd force_tick.
    // Dispatch the two lead-in ticks to both clients so their current_tick
    // advances to the apply tick in lockstep (each client applies its own
    // rehydrated/queued entry when its ReceiveTick reaches tick 3). No
    // AppliedWorldMutation for request 77 fires before the apply tick.
    for _ in 0..2 {
        let lead_in = server.force_tick();
        assert!(
            !lead_in.iter().any(|o| matches!(
                o,
                ServerOutput::SendTick {
                    world_mutations_applied,
                    ..
                } if world_mutations_applied.iter().any(|a| a.request_id == 77)
            )),
            "lead-in tick: power-topology not applied yet"
        );
        dispatch_to_client(&mut server, &lead_in, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &lead_in, handle_b, &mut client_b);
    }

    // Run the apply tick (tick 3) and verify all three ended up with the same
    // power-network state (both request-allocated nodes share one network).
    let tick_outputs = server.force_tick();
    // Intercept the SendTick to capture id_mappings from AppliedWorldMutation
    // (handle_a's tick carries it; the applied envelope is broadcast).
    let applied = tick_outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::SendTick {
                world_mutations_applied,
                ..
            } => world_mutations_applied
                .iter()
                .find(|a| a.request_id == 77)
                .cloned(),
            _ => None,
        })
        .expect("expected AppliedWorldMutation for request_id=77");
    assert!(applied.op_failures.is_empty(), "{:?}", applied.op_failures);
    assert_eq!(applied.id_mappings.power_nodes.len(), 2);
    dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);

    let world = factory_types::WorldId(0);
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
        let w = factory_types::WorldId(0);
        let net_a = c.world(w).unwrap().network_for_node(new_node_a);
        let net_b = c.world(w).unwrap().network_for_node(new_node_b);
        assert_eq!(net_a, server_net_a, "{label}: node_a network mismatch");
        assert_eq!(net_b, server_net_b, "{label}: node_b network mismatch");
    }
}

#[test]
fn snapshot_rehydrates_subscribed_world() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    // Client joins in networked mode
    let mut client = NetworkedClient::new();
    assert_eq!(client.state(), factory_client::ClientState::AwaitingWelcome);

    // Connect + subscribe + on-demand resync. The welcome
    // is empty and the snapshot is shipped only in response to
    // ClientRequestResync.
    let mut outputs = register_client(&mut server, ClientHandle(1), &[factory_types::WorldId(0)]);
    outputs.extend(server.process(ServerInput::ClientRequestResync {
        client: ClientHandle(1),
        at_tick: 0,
        local_checksum: None,
        world_subset: None,
    }));

    for output in &outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_worlds,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_worlds: assigned_worlds.clone(),
                    initial_tick: *initial_tick,
                });
                // Empty welcome transitions straight to Running.
                assert_eq!(client.state(), factory_client::ClientState::Running);
            }
            ServerOutput::SendWorldSubscribed { ack, .. } => {
                client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
            }
            // Resync stream variants.
            ServerOutput::SendUniverseContext { context, .. } => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { bundle, .. } => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                tag,
                world,
                payload,
                ..
            } => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                at_tick,
                worlds,
                assigned_worlds,
                ..
            } => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: factory_protocol::ResyncKind::Full,
                });
            }
            _ => {}
        }
    }

    assert_eq!(client.state(), factory_client::ClientState::Running);

    // Client should have the segment after the resync delivered the
    // universe snapshot.
    assert!(
        client
            .world(factory_types::WorldId(0))
            .unwrap()
            .storage_count(segment_id)
            .is_some()
    );
}

#[test]
fn multiple_segments_snapshot_sync() {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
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
        .build_for_world(&universe, world);
    let seg_id_1 = universe.add_segment(world, segment1).unwrap();

    let segment2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(item_b, 3, 20).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg_id_2 = universe.add_segment(world, segment2).unwrap();

    let mut server = DedicatedServer::new(universe);

    // Run 200 ticks
    for _ in 0..200 {
        server.force_tick();
    }

    // Late-join client with both segments
    let handle = ClientHandle(1);
    let mut outputs = register_client(&mut server, handle, &[factory_types::WorldId(0)]);
    // Snapshot is on-demand.
    outputs.extend(server.process(ServerInput::ClientRequestResync {
        client: handle,
        at_tick: 0,
        local_checksum: None,
        world_subset: None,
    }));
    let current = server.current_tick();
    let _ = server.process(ServerInput::ClientTickAck {
        client: handle,
        tick: current,
    });

    let mut client = NetworkedClient::new();
    for output in &outputs {
        match output {
            ServerOutput::SendWelcome {
                assigned_worlds,
                initial_tick,
                ..
            } => {
                client.process(ClientInput::ReceiveWelcome {
                    assigned_worlds: assigned_worlds.clone(),
                    initial_tick: *initial_tick,
                });
            }
            ServerOutput::SendWorldSubscribed { ack, .. } => {
                client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
            }
            // Resync stream variants.
            ServerOutput::SendUniverseContext { context, .. } => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { bundle, .. } => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                tag,
                world,
                payload,
                ..
            } => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                at_tick,
                worlds,
                assigned_worlds,
                ..
            } => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: factory_protocol::ResyncKind::Full,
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
            .world(factory_types::WorldId(0))
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
            .unwrap(),
        s1_server
    );
    assert_eq!(
        client
            .world(factory_types::WorldId(0))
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
            .world(factory_types::WorldId(0))
            .unwrap()
            .storage_item_count(StorageRef::new(seg_id_1, StorageId::new(0)))
            .unwrap(),
        s1_after
    );
    assert_eq!(
        client
            .world(factory_types::WorldId(0))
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
        let request = SegmentMutationRequest {
            request_id: i,
            segment_id,
            operations: vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, cfg),
            }],
        };
        let outputs = server.process(ServerInput::ClientMutation {
            client: handle_a,
            request,
        });
        for output in &outputs {
            if let ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } = output {
                client_a.process(ClientInput::ReceiveSegmentMutationScheduled(
                    scheduled.clone(),
                ));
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
            .world(factory_types::WorldId(0))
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
                segment_mutations_applied,
                world_mutations_applied: _,
                world_checksums,
            } if *c == handle => {
                client.process(ClientInput::ReceiveTick {
                    tick: *tick,
                    segment_mutations_applied: segment_mutations_applied.clone(),
                    world_mutations_applied: Arc::from([]),
                    world_checksums: world_checksums.clone(),
                });
            }
            // Paired drone/spatial sibling.
            ServerOutput::SendAddonTick {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonTick {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                client.process(ClientInput::ReceiveSegmentMutationScheduled(
                    scheduled.clone(),
                ));
            }
            // The addon-frame scheduled broadcast (spatial-segment
            // or ghost). Route to the recipient only (the wire pre-filters by
            // world ownership; embedders honor the list).
            ServerOutput::BroadcastAddonScheduled {
                recipients,
                tag,
                payload,
            } if recipients.contains(&handle) => {
                client.process(ClientInput::ReceiveAddonScheduled {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            ServerOutput::RejectAddonMutation {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonMutationRejected {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            // Resync stream variants.
            ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                client: c,
                tag,
                world,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                client: c,
                at_tick,
                worlds,
                assigned_worlds,
                kind,
            } if *c == handle => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: *kind,
                });
            }
            // Route the cancel broadcast (the cancel-of-committed-Add
            // path emits one) so the client drops the scheduled born-config Add at
            // its tick-aligned `cancel_at_tick`. (Ghost cancels ride this arm via
            // that wire event.)
            ServerOutput::BroadcastCancelled {
                recipients,
                cancelled,
            } if recipients.contains(&handle) => {
                client.process(ClientInput::ReceiveCancelled(cancelled.clone()));
            }
            _ => {}
        }
    }
}

/// Dispatch server outputs to a single client, forwarding acks back to the server.
// Returns the client's **tick-phase** `ClientOutput`s (the `SendTick` arm — where
// the sim runs and the construction ingest surfaces `GhostBuildFailed`
// etc.). Existing statement-position callers ignore the return.
fn dispatch_to_client(
    server: &mut DedicatedServer,
    outputs: &[ServerOutput],
    handle: ClientHandle,
    client: &mut NetworkedClient,
) -> Vec<ClientOutput> {
    let mut collected: Vec<ClientOutput> = Vec::new();
    for output in outputs {
        match output {
            ServerOutput::SendTick {
                client: c,
                tick,
                segment_mutations_applied,
                world_mutations_applied: _,
                world_checksums,
            } if *c == handle => {
                let client_outputs = client.process(ClientInput::ReceiveTick {
                    tick: *tick,
                    segment_mutations_applied: segment_mutations_applied.clone(),
                    world_mutations_applied: Arc::from([]),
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
                collected.extend(client_outputs);
            }
            // Paired drone/spatial sibling.
            // Emitted by the server immediately before the `SendTick`;
            // deliver it the same way so drone outputs reach the
            // client. (`ReceiveAddonTick` produces no `ClientOutput`,
            // so no ack-forwarding is needed here.)
            ServerOutput::SendAddonTick {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonTick {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                client.process(ClientInput::ReceiveSegmentMutationScheduled(
                    scheduled.clone(),
                ));
            }
            // The addon-frame scheduled broadcast (spatial-segment
            // or ghost). Route to the recipient only (world-scoped fan-out).
            ServerOutput::BroadcastAddonScheduled {
                recipients,
                tag,
                payload,
            } if recipients.contains(&handle) => {
                client.process(ClientInput::ReceiveAddonScheduled {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            ServerOutput::RejectAddonMutation {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonMutationRejected {
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
            ServerOutput::RejectMutation {
                client: c,
                rejection,
            } if *c == handle => {
                client.process(ClientInput::ReceiveSegmentMutationRejected(
                    rejection.clone(),
                ));
            }
            // Resync stream variants.
            ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                client.process(ClientInput::ReceiveUniverseContext {
                    context: context.clone(),
                });
            }
            ServerOutput::SendAddonUniverseCtx {
                client: c,
                tag,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonUniverseContext {
                    tag: *tag,
                    payload: (**payload).clone(),
                });
            }
            ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                client.process(ClientInput::ReceiveWorldSnapshot {
                    bundle: bundle.clone(),
                });
            }
            ServerOutput::SendAddonWorldSnapshot {
                client: c,
                tag,
                world,
                payload,
            } if *c == handle => {
                client.process(ClientInput::ReceiveAddonWorldSnapshot {
                    tag: *tag,
                    world: *world,
                    payload: payload.clone(),
                });
            }
            ServerOutput::ResyncComplete {
                client: c,
                at_tick,
                worlds,
                assigned_worlds,
                kind,
            } if *c == handle => {
                client.process(ClientInput::ReceiveResyncComplete {
                    at_tick: *at_tick,
                    worlds: worlds.clone(),
                    assigned_worlds: assigned_worlds.clone(),
                    kind: *kind,
                });
            }
            // Route the cancel broadcast (the cancel-of-committed-Add
            // path emits one) so the client drops the scheduled born-config Add at
            // its tick-aligned `cancel_at_tick`. (Ghost cancels ride this arm via
            // that wire event.)
            ServerOutput::BroadcastCancelled {
                recipients,
                cancelled,
            } if recipients.contains(&handle) => {
                client.process(ClientInput::ReceiveCancelled(cancelled.clone()));
            }
            _ => {}
        }
    }
    collected
}

// =============================================================================
// Drift Detection & Resync Tests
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
// Resync is client-initiated: the server never sends a snapshot
// speculatively based on drift. Liveness is enforced as a single hard
// timeout (`LIVENESS_TIMEOUT_TICKS`) on the last observed ack; snapshot
// delivery resets `acked_tick` so the client gets a fresh window to
// process the snapshot before the same drift check fires.
// -----------------------------------------------------------------------------

/// Submitting a `ClientRequestResync` triggers the resync stream
/// (`SendUniverseContext` + `SendWorldSnapshot` + `ResyncComplete`) for that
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
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: Some(0xDEADBEEF),
        world_subset: None,
    });

    // The resync stream emits SendUniverseContext +
    // SendWorldSnapshot per world + ResyncComplete (terminator).
    let saw_context = outputs.iter().any(|o| {
        matches!(
            o,
            ServerOutput::SendUniverseContext { client: c, .. } if *c == handle
        )
    });
    let saw_complete = outputs.iter().any(|o| {
        matches!(
            o,
            ServerOutput::ResyncComplete { client: c, .. } if *c == handle
        )
    });
    assert!(
        saw_context && saw_complete,
        "ClientRequestResync should produce SendUniverseContext + ResyncComplete, got {outputs:?}"
    );
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync),
        "client should be AwaitingResync after receiving resync stream"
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
        client: handle,
        at_tick: 0,
        local_checksum: Some(0),
        world_subset: None,
    });
    // SendUniverseContext is the universe-tier head of the
    // resync stream.
    assert!(first.iter().any(|o| matches!(
        o,
        ServerOutput::SendUniverseContext { client: c, .. } if *c == handle
    )));
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Second request (while still AwaitingResync) must be dropped.
    let second = server.process(ServerInput::ClientRequestResync {
        client: handle,
        at_tick: 0,
        local_checksum: Some(0),
        world_subset: None,
    });
    assert!(
        !second.iter().any(|o| matches!(
            o,
            ServerOutput::SendUniverseContext { client: c, .. } if *c == handle
        )),
        "duplicate resync request should not produce a second resync stream"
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
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: Some(0),
        world_subset: None,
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

/// If a client requests resync but then never acks, the server
/// disconnects it once the snapshot's `LIVENESS_TIMEOUT_TICKS` window
/// elapses (snapshot delivery resets `acked_tick` to give a fresh
/// window).
#[test]
fn resync_timeout_disconnects_client() {
    let (mut server, segment_id, _cfg) = setup_production_server();

    let handle = ClientHandle(1);
    let _client = join_client_via_snapshot(&mut server, handle, segment_id);

    // Trigger resync.
    server.process(ServerInput::ClientRequestResync {
        client: handle,
        at_tick: 0,
        local_checksum: Some(0),
        world_subset: None,
    });
    assert_eq!(
        server.client_sync_state(handle),
        Some(ClientSyncState::AwaitingResync)
    );

    // Advance well past LIVENESS_TIMEOUT_TICKS (= 480).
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
        client: handle,
        at_tick: server.current_tick(),
        local_checksum: Some(0),
        world_subset: None,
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
        .world(factory_types::WorldId(0))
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
// Wire-ingress generation validation
// =============================================================================

/// Apply-time: a mid-batch stale ref surfaces as a per-op
/// `operation_failures` entry while the other ops still apply. Locks
/// in the per-op best-effort contract — a single stale ref must not
/// abort the whole batch.
#[test]
fn wire_validation_best_effort_reports_per_op_stale_ref() {
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::FactorySpec;
    use factory_protocol::mutation::SegmentMutationRequest;

    let mut h = TestHarness::new(1);

    // Add two factories so we have two real ids with known generation 0.
    h.submit_mutation(
        0,
        vec![
            CoreSegmentOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, h.cfg),
            },
            CoreSegmentOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, h.cfg),
            },
        ],
    );
    // min_apply_latency floor is 3: the AddFactory batch applies on the 3rd tick.
    h.tick();
    h.tick();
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

    // Two-op batch: op 0 removes factory[0] with valid gen, op 1
    // attempts to remove factory[1] with STALE gen (99). Op 0 should
    // commit; op 1 should fail and land in `operation_failures`.
    let client_handle = h.clients[0].0;
    let request_id = 1234u64;
    let _submit = h.server.process(ServerInput::ClientMutation {
        client: client_handle,
        request: SegmentMutationRequest {
            request_id,
            segment_id: h.segment_id,
            operations: vec![
                CoreSegmentOp::RemoveFactory {
                    factory: FactoryIdRef::existing(live_ids[0], FactoryGeneration::ZERO),
                    cascade: true,
                },
                CoreSegmentOp::RemoveFactory {
                    factory: FactoryIdRef::existing(live_ids[1], FactoryGeneration::from_raw(99)),
                    cascade: true,
                },
            ],
        },
    });
    // The remove batch was submitted at tick 3; it applies on its own 3rd
    // force_tick.
    let _ = h.server.force_tick();
    let _ = h.server.force_tick();
    let tick_outputs = h.server.force_tick();

    // Assertion: factory[0] IS removed (valid op applied), factory[1] is
    // still alive (stale op did not apply), AppliedSegmentMutation carries the
    // per-op failure for op 1.
    let seg = h.server.universe().segment(h.segment_id).unwrap();
    let seg = seg.lock().unwrap();
    assert!(
        !seg.factory_arrays().is_valid(live_ids[0]),
        "valid-gen remove should have applied (partial success)"
    );
    assert!(
        seg.factory_arrays().is_valid(live_ids[1]),
        "stale-gen remove must not have applied"
    );
    drop(seg);

    // Locate the AppliedSegmentMutation carrying our request_id and verify
    // op_index = 1 is reported as a direct failure (not dependency).
    let applied = tick_outputs.into_iter().find_map(|o| match o {
        ServerOutput::SendTick {
            segment_mutations_applied,
            ..
        } => segment_mutations_applied
            .iter()
            .find(|m| m.request_id == request_id)
            .cloned(),
        _ => None,
    });
    let applied = applied.expect("AppliedSegmentMutation for request_id");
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

/// `AddEdge` with a stale router generation in an endpoint surfaces
/// as a per-op `operation_failures` entry at apply time. Generation
/// claims on `AddEdge` endpoints must reach the validator (a regression
/// would silently drop them and apply against a reused slot).
#[test]
fn wire_validation_stale_router_generation_in_add_edge_surfaces_as_op_failure() {
    use factory_core::logistics::RouterPortSlot;
    use factory_core::logistics::router::RouterPortKind;
    use factory_core::world::RouterIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, RouterSpec,
    };
    use factory_protocol::mutation::SegmentMutationRequest;

    let mut h = TestHarness::new(1);

    // Add a router so it has a real generation.
    h.submit_mutation(
        0,
        vec![CoreSegmentOp::AddRouter {
            spec: RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 1,
                rr_output_count: 0,
            },
        }],
    );
    // min_apply_latency floor is 3: the AddRouter applies on the 3rd tick.
    h.tick();
    h.tick();
    h.tick();

    let router_id = {
        let seg = h.server.universe().segment(h.segment_id).unwrap();
        let seg = seg.lock().unwrap();
        (0u16..u16::MAX)
            .map(factory_types::RouterId::new)
            .find(|id| seg.router_arrays().is_valid(*id))
            .expect("router present after add")
    };

    let bad_request_id = 7777u64;
    let client_handle = h.clients[0].0;
    let _submit = h.server.process(ServerInput::ClientMutation {
        client: client_handle,
        request: SegmentMutationRequest {
            request_id: bad_request_id,
            segment_id: h.segment_id,
            operations: vec![CoreSegmentOp::AddEdge {
                spec: PendingEdgeSpec {
                    from: BeltEndpointRef::Dangling,
                    to: BeltEndpointRef::Connected(ConnectionTarget::Router {
                        router: RouterIdRef::External {
                            id: router_id,
                            generation: RouterGeneration::from_raw(77),
                        },
                        slot: RouterPortSlot::append(RouterPortKind::Priority),
                    }),
                    belt_length: 128,
                    belt_speed: 1,
                },
            }],
        },
    });
    // The AddEdge batch was submitted at tick 3; it applies on its own 3rd
    // force_tick.
    let _ = h.server.force_tick();
    let _ = h.server.force_tick();
    let tick_outputs = h.server.force_tick();

    let applied = tick_outputs.into_iter().find_map(|o| match o {
        ServerOutput::SendTick {
            segment_mutations_applied,
            ..
        } => segment_mutations_applied
            .iter()
            .find(|m| m.request_id == bad_request_id)
            .cloned(),
        _ => None,
    });
    let applied = applied.expect("AppliedSegmentMutation for bad request");
    assert_eq!(applied.operation_failures.len(), 1);
    let (op_index, info) = &applied.operation_failures[0];
    assert_eq!(*op_index, 0);
    assert!(
        info.reason.to_lowercase().contains("stale")
            || info.reason.to_lowercase().contains("router"),
        "failure reason should mention stale/router: {}",
        info.reason,
    );
}

// NOTE: Two tests were removed when the `testing` feature was dropped:
//   - wire_pending_ref_cascade_drops_when_target_addedge_filtered
//   - lockstep_remap_when_addedge_filtered_with_downstream_pending_ref
// Both built SegmentOp values with literal positional pending refs
// (BeltIdRef::Pending(PendingBeltId::from_position_for_tests(N))) to
// exercise wire-layer cascade + remap through the full server pipeline.
// Without the testing feature the typed positional constructor is no
// longer reachable from out-of-crate integration tests.
//
// The underlying wire-layer cascade machinery is still covered directly
// in factory-core/src/world/wire_ops.rs cfg(test) mod tests:
//   - remap_dropped_target_surfaces_cascade
//   - remap_pending_tank_ref_round_trip
//   - remap_in_place_rewrites_pending_belt_ref
// What is no longer end-to-end tested at this layer is the lockstep
// contract through cascade. If that regression coverage is needed,
// revisit the testing-feature decision or move setup_production_server
// machinery in-crate.

// =============================================================================
// Lockstep determinism regression
// =============================================================================

/// Lockstep premise test: server + two networked clients applying the
/// same mutation stream produce byte-identical `Universe::state_hash`
/// after every tick. Exercises per-kind allocation (storage, factory,
/// router) and slot reuse (remove-then-add) so free-list LIFO
/// determinism is stressed across participants.
///
/// Cross-batch refs (`PendingInScheduled`) are intentionally *not* used
/// here — pre-refactor, the client-side apply path panics on them in
/// `From<FooIdRef> for BuilderFooRef`. This test is the baseline: it
/// must pass today, and must keep passing after the client-side resolver
/// lands. A sibling test exercising cross-batch refs will be added once
/// the client-side resolver is in place.
#[test]
fn determinism_two_clients_agree_on_state_hash() {
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::{FactorySpec, RouterSpec};
    use factory_types::DenseId;

    let (mut server, segment_id, cfg) = setup_production_server();

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    let check =
        |label: &str, server: &DedicatedServer, a: &NetworkedClient, b: &NetworkedClient| {
            let server_hash = server.spatial().state_hash(server.universe());
            let a_hash = a.spatial().state_hash(a.universe());
            let b_hash = b.spatial().state_hash(b.universe());
            assert_eq!(
                a_hash, server_hash,
                "client A diverged at {label} (a={a_hash:016x}, server={server_hash:016x})",
            );
            assert_eq!(
                b_hash, server_hash,
                "client B diverged at {label} (b={b_hash:016x}, server={server_hash:016x})",
            );
        };

    // Baseline after joins (before any mutations).
    check("post-join", &server, &client_a, &client_b);

    // Find one live factory on the server; clients agree by invariant.
    let first_live_factory =
        |server: &DedicatedServer| -> Option<(factory_types::FactoryId, FactoryGeneration)> {
            let seg = server.universe().segment(segment_id).unwrap();
            let seg = seg.lock().unwrap();
            let arrays = seg.factory_arrays();
            let id = (0u16..u16::MAX)
                .map(factory_types::FactoryId::new)
                .find(|id| arrays.is_valid(*id))?;
            let generation = arrays.generation(id.to_index())?;
            Some((id, generation))
        };

    let mut request_id: u64 = 0;
    let mut submit = |server: &mut DedicatedServer,
                      client_a: &mut NetworkedClient,
                      client_b: &mut NetworkedClient,
                      originator: ClientHandle,
                      ops: Vec<CoreSegmentOp>| {
        request_id += 1;
        let outputs = server.process(ServerInput::ClientMutation {
            client: originator,
            request: SegmentMutationRequest {
                request_id,
                segment_id,
                operations: ops,
            },
        });
        // Broadcast SegmentMutationScheduled to both clients so each
        // re-applies the same batch locally at its apply tick.
        dispatch_to_client(server, &outputs, handle_a, client_a);
        dispatch_to_client(server, &outputs, handle_b, client_b);
    };

    // Mixed workload across 20 ticks alternating originators.
    for tick in 0u32..20 {
        let originator = if tick.is_multiple_of(2) {
            handle_a
        } else {
            handle_b
        };
        match tick {
            0..=4 => {
                submit(
                    &mut server,
                    &mut client_a,
                    &mut client_b,
                    originator,
                    vec![
                        CoreSegmentOp::AddStorage {
                            spec: StorageSpec::new(500, cfg),
                        },
                        CoreSegmentOp::AddFactory {
                            spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
                        },
                        CoreSegmentOp::AddRouter {
                            spec: RouterSpec {
                                priority_input_count: 1,
                                rr_input_count: 0,
                                priority_output_count: 1,
                                rr_output_count: 0,
                            },
                        },
                    ],
                );
            }
            5..=9 => {
                if let Some((id, generation)) = first_live_factory(&server) {
                    submit(
                        &mut server,
                        &mut client_a,
                        &mut client_b,
                        originator,
                        vec![CoreSegmentOp::RemoveFactory {
                            factory: FactoryIdRef::existing(id, generation),
                            cascade: true,
                        }],
                    );
                }
            }
            _ => {
                submit(
                    &mut server,
                    &mut client_a,
                    &mut client_b,
                    originator,
                    vec![CoreSegmentOp::AddFactory {
                        spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
                    }],
                );
            }
        }
        let tick_outputs = server.force_tick();
        dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);
        check(&format!("after tick {tick}"), &server, &client_a, &client_b);
    }
}

/// Cross-batch refs via `PendingInScheduled` must resolve identically on
/// server + every networked client. This exercises the
/// [`factory_protocol::resolver`] path from the client side: the client
/// populates `handle_mappings` from its own local apply, then uses that
/// mirror to rewrite refs in the next batch before the builder sees them.
///
/// Workflow:
/// - Client A submits batch1 (AddFactory) with an explicit handle.
/// - Client A submits batch2 (SetFactoryRecipe via
///   `FactoryIdRef::PendingInScheduled { handle: H1, op_index: 0 }`)
///   in the same tick, before batch1 applies.
/// - Server schedules both; broadcasts both to both clients.
/// - Both clients + server apply each batch locally at its
///   `apply_at_tick`; the resolver on each participant rewrites the
///   cross-batch ref to `Existing` using the just-populated
///   `handle_mappings`.
/// - State converges: `state_hash` byte-identical across all three.
///
/// Pre-refactor this test would panic on client apply (the
/// `From<FactoryIdRef> for BuilderFactoryRef` safety net in
/// `factory-core`). Post-refactor the resolver fires first and the
/// panic arm is dead.
#[test]
fn cross_batch_refs_resolve_on_networked_clients() {
    use factory_core::production::Recipe;
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::FactorySpec;

    let (mut server, segment_id, cfg) = setup_production_server_with_floor(4);
    // Bump the apply-latency floor so batch1 and batch2 are both
    // pending when batch2 is submitted — otherwise batch1 would apply
    // at tick 1 and batch2 at tick 2, and the "cross-batch" ref
    // degenerates into "cross-tick" with batch1's handle already
    // `Applied` when batch2 reaches the resolver (nothing new
    // exercised).

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    let check =
        |label: &str, server: &DedicatedServer, a: &NetworkedClient, b: &NetworkedClient| {
            let server_hash = server.spatial().state_hash(server.universe());
            let a_hash = a.spatial().state_hash(a.universe());
            let b_hash = b.spatial().state_hash(b.universe());
            assert_eq!(
                a_hash, server_hash,
                "client A diverged at {label} (a={a_hash:016x}, server={server_hash:016x})",
            );
            assert_eq!(
                b_hash, server_hash,
                "client B diverged at {label} (b={b_hash:016x}, server={server_hash:016x})",
            );
        };

    check("post-join", &server, &client_a, &client_b);

    // Batch 1: AddFactory. Server allocates the handle; we read it back
    // from the `SegmentMutationScheduled` broadcast so batch 2 can name it.
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 100,
            segment_id,
            operations: vec![CoreSegmentOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
            }],
        },
    });
    let batch1_handle = outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: s, .. }
                if s.request_id == 100 =>
            {
                Some(s.handle)
            }
            _ => None,
        })
        .expect("batch 1 broadcast carries server-allocated handle");
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);

    // Batch 2: SetFactoryRecipe via PendingInScheduled, submitted
    // before batch1 applies. Same-tick submission; batch2 resolves
    // against batch1's mappings during its own apply on every
    // participant.
    let recipe = Recipe {
        input_requirements: vec![],
        output_products: vec![],
        fluid_inputs: vec![],
        fluid_outputs: vec![],
        research_contributions: vec![],
    };
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 101,
            segment_id,
            operations: vec![CoreSegmentOp::SetFactoryRecipe {
                factory: FactoryIdRef::pending_in_scheduled(batch1_handle, 0),
                recipe,
                ticks_per_cycle: 30,
            }],
        },
    });
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);

    // Tick forward until both batches have applied everywhere. With
    // min_apply_latency = 4, batch1 applies at the tick it reaches
    // the pending queue + 4.
    let mut saw_recipe_apply = false;
    for _ in 0..8 {
        let tick_outputs = server.force_tick();
        // Positive assertion on apply-time behavior: the SetFactoryRecipe
        // op (request_id 101) must surface in `segment_mutations_applied` with
        // an empty `operation_failures`, proving the cross-batch ref
        // actually resolved (vs. all three participants silently
        // dropping it via a shared bug).
        for output in &tick_outputs {
            if let ServerOutput::SendTick {
                segment_mutations_applied,
                ..
            } = output
            {
                for applied in segment_mutations_applied.iter() {
                    if applied.request_id == 101 {
                        saw_recipe_apply = true;
                        assert!(
                            applied.operation_failures.is_empty(),
                            "cross-batch SetFactoryRecipe should resolve cleanly; \
                             got failures: {:?}",
                            applied.operation_failures,
                        );
                    }
                }
            }
        }
        dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);
        check("cross-batch tick", &server, &client_a, &client_b);
    }
    assert!(
        saw_recipe_apply,
        "batch2 (SetFactoryRecipe via PendingInScheduled) must apply within the 8-tick window"
    );

    // Confirm the factory actually has the recipe set on all three
    // participants — the strongest positive assertion possible.
    let factory_recipe_set = |universe: &factory_core::world::Universe| -> bool {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let arrays = seg.factory_arrays();
        (0u16..u16::MAX)
            .map(factory_types::FactoryId::new)
            .any(|id| {
                arrays
                    .config(id)
                    .is_some_and(|cfg| cfg.recipe.is_some() && !cfg.is_no_recipe())
            })
    };
    assert!(
        factory_recipe_set(server.universe()),
        "server factory should have recipe set after cross-batch apply"
    );
    assert!(
        factory_recipe_set(client_a.universe()),
        "client A factory should have recipe set after cross-batch apply"
    );
    assert!(
        factory_recipe_set(client_b.universe()),
        "client B factory should have recipe set after cross-batch apply"
    );
}

/// Stale-generation regression: server + 2 clients stay in lockstep when
/// a batch cites `Existing { id, generation }` for a slot that was
/// reused after the submission was in flight.
///
/// Before the wire-validation pass was added to the client, server
/// filtered the stale op while the client silently applied it to the
/// reused entity — divergent `state_hash` on the next tick.
#[test]
fn stale_generation_filter_matches_across_server_and_clients() {
    use factory_core::production::Recipe;
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::DenseId;

    let (mut server, segment_id, cfg) = setup_production_server();

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    let check =
        |label: &str, server: &DedicatedServer, a: &NetworkedClient, b: &NetworkedClient| {
            let server_hash = server.spatial().state_hash(server.universe());
            let a_hash = a.spatial().state_hash(a.universe());
            let b_hash = b.spatial().state_hash(b.universe());
            assert_eq!(a_hash, server_hash, "client A diverged at {label}");
            assert_eq!(b_hash, server_hash, "client B diverged at {label}");
        };

    let run_tick =
        |server: &mut DedicatedServer, a: &mut NetworkedClient, b: &mut NetworkedClient| {
            let outputs = server.force_tick();
            dispatch_to_client(server, &outputs, handle_a, a);
            dispatch_to_client(server, &outputs, handle_b, b);
        };

    let submit = |server: &mut DedicatedServer,
                  a: &mut NetworkedClient,
                  b: &mut NetworkedClient,
                  request_id: u64,
                  ops: Vec<CoreSegmentOp>| {
        let outputs = server.process(ServerInput::ClientMutation {
            client: handle_a,
            request: SegmentMutationRequest {
                request_id,
                segment_id,
                operations: ops,
            },
        });
        dispatch_to_client(server, &outputs, handle_a, a);
        dispatch_to_client(server, &outputs, handle_b, b);
    };

    // 1. Allocate a factory (will get some id, gen=0).
    submit(
        &mut server,
        &mut client_a,
        &mut client_b,
        1,
        vec![CoreSegmentOp::AddFactory {
            spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
        }],
    );
    // min_apply_latency floor is 3: each numbered step applies on its 3rd tick.
    for _ in 0..3 {
        run_tick(&mut server, &mut client_a, &mut client_b);
    }
    let original_id = {
        let seg = server.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let arrays = seg.factory_arrays();
        (0u16..u16::MAX)
            .map(factory_types::FactoryId::new)
            .find(|id| arrays.is_valid(*id))
            .expect("factory present after add")
    };

    // 2. Remove it — slot now free with gen 0 retired.
    submit(
        &mut server,
        &mut client_a,
        &mut client_b,
        2,
        vec![CoreSegmentOp::RemoveFactory {
            factory: FactoryIdRef::existing(original_id, FactoryGeneration::ZERO),
            cascade: true,
        }],
    );
    for _ in 0..3 {
        run_tick(&mut server, &mut client_a, &mut client_b);
    }

    // 3. Add a new factory. The allocator reuses the freed slot and bumps
    //    its generation to 1.
    submit(
        &mut server,
        &mut client_a,
        &mut client_b,
        3,
        vec![CoreSegmentOp::AddFactory {
            spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
        }],
    );
    for _ in 0..3 {
        run_tick(&mut server, &mut client_a, &mut client_b);
    }
    let reused_generation = {
        let seg = server.universe().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        seg.factory_arrays()
            .generation(original_id.to_index())
            .unwrap()
    };
    assert_eq!(reused_generation.raw(), 1, "slot should have been reused");

    // 4. Submit a batch citing `Existing { id, generation: 0 }` — stale.
    //    Server's wire validator filters it; client's (now matching
    //    pre-pass) does the same. Without the client filter, the
    //    builder's `From<FactoryIdRef>` drops the generation and the
    //    `SetFactoryRecipe` silently binds to the new factory at gen 1,
    //    diverging state between server and clients.
    let recipe = Recipe {
        input_requirements: vec![],
        output_products: vec![],
        fluid_inputs: vec![],
        fluid_outputs: vec![],
        research_contributions: vec![],
    };
    submit(
        &mut server,
        &mut client_a,
        &mut client_b,
        4,
        vec![CoreSegmentOp::SetFactoryRecipe {
            factory: FactoryIdRef::existing(original_id, FactoryGeneration::ZERO),
            recipe,
            ticks_per_cycle: 30,
        }],
    );
    for _ in 0..3 {
        run_tick(&mut server, &mut client_a, &mut client_b);
    }
    check("stale-ref tick", &server, &client_a, &client_b);

    // Run a few more ticks to confirm sustained parity.
    for _ in 0..5 {
        run_tick(&mut server, &mut client_a, &mut client_b);
        check("post-stale tick", &server, &client_a, &client_b);
    }
}

/// Multi-ref cross-batch test: `AddEdge` with two `PendingInScheduled`
/// endpoints, one resolvable and one not, must short-circuit on the
/// first failure identically on server + every client. Verifies the
/// resolver's `if !*$failed` gate in `rewrite_ref!` + parity of
/// `rewrite_buffered_node`'s early-return.
#[test]
fn cross_batch_add_edge_multi_ref_short_circuits_identically() {
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::{
        BeltEndpointRef, BufferedNodeRef, ConnectionTarget, FactorySpec, PendingEdgeSpec,
    };
    use factory_protocol::ScheduledMutationHandle;

    let (mut server, segment_id, cfg) = setup_production_server_with_floor(4);

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Bogus handle: unallocated seq — will fail resolution with
    // `UnresolvedHandle`. Server-only allocation: prefix is always 0.
    let bogus_handle = ScheduledMutationHandle::new(factory_protocol::SERVER_ORIGIN_PREFIX, 9999);

    // Batch 1: AddFactory so `real_handle`'s SegmentIdMappings will contain a
    // resolvable FactoryIdRef::PendingInScheduled { handle, op_index: 0 }.
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 50,
            segment_id,
            operations: vec![CoreSegmentOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 1, 1, cfg),
            }],
        },
    });
    let real_handle = outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: s, .. }
                if s.request_id == 50 =>
            {
                Some(s.handle)
            }
            _ => None,
        })
        .expect("batch 1 broadcast carries server-allocated handle");
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);

    // Batch 2: AddEdge with one resolvable endpoint (factory from
    // batch 1) and one bogus (handle that will never exist). The
    // resolver must filter this op without rewriting the resolvable
    // side's ref — the short-circuit guarantees only one
    // `UnresolvedHandle` entry per op regardless of endpoint count.
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 51,
            segment_id,
            operations: vec![CoreSegmentOp::AddEdge {
                spec: PendingEdgeSpec {
                    from: BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                        node: BufferedNodeRef::ScheduledFactory {
                            handle: real_handle,
                            op_index: 0,
                        },
                        index: 0,
                    }),
                    to: BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                        node: BufferedNodeRef::ScheduledFactory {
                            handle: bogus_handle,
                            op_index: 0,
                        },
                        index: 0,
                    }),
                    belt_length: 128,
                    belt_speed: 1,
                },
            }],
        },
    });
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);
    dispatch_to_client(&mut server, &outputs, handle_b, &mut client_b);

    // Tick through apply. state_hash must stay identical — the
    // filter is the same on every participant. Also confirm the
    // apply broadcast reports exactly one op_failure for op_index 0
    // (the short-circuit ensures no duplicate entries).
    let mut saw_apply = false;
    for _ in 0..8 {
        let tick_outputs = server.force_tick();
        for output in &tick_outputs {
            if let ServerOutput::SendTick {
                segment_mutations_applied,
                ..
            } = output
            {
                for applied in segment_mutations_applied.iter() {
                    if applied.request_id == 51 {
                        saw_apply = true;
                        let cb_failures: Vec<_> = applied
                            .operation_failures
                            .iter()
                            .filter(|(_, info)| info.reason.contains("UnresolvedHandle"))
                            .collect();
                        assert_eq!(
                            cb_failures.len(),
                            1,
                            "short-circuit should produce exactly one UnresolvedHandle failure; \
                             got: {:?}",
                            applied.operation_failures,
                        );
                    }
                }
            }
        }
        dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);
        let server_hash = server.spatial().state_hash(server.universe());
        assert_eq!(
            client_a.spatial().state_hash(client_a.universe()),
            server_hash
        );
        assert_eq!(
            client_b.spatial().state_hash(client_b.universe()),
            server_hash
        );
    }
    assert!(
        saw_apply,
        "batch2 apply broadcast should have been observed"
    );
}

/// Late-join client receives a snapshot whose `pending_segment_mutations` cite
/// a pre-snapshot handle via `PendingInScheduled`. Without the new
/// `handle_id_mappings` field on the snapshot wire, that client would
/// drop the referencing op (local `UnresolvedHandle`) while the server
/// successfully applies it — a lockstep divergence. With the field, the
/// snapshot ships the reachable mappings and the late-join client
/// resolves identically.
#[test]
fn late_join_receives_handle_mappings_for_pending_cross_batch_refs() {
    use factory_core::production::Recipe;
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp as CoreSegmentOp;
    use factory_core::world::mutation::FactorySpec;

    let (mut server, segment_id, cfg) = setup_production_server_with_floor(4);
    // 4-tick floor so batch1 and batch2 can both be submitted before
    // batch1 applies.

    let handle_a = ClientHandle(1);
    let mut client_a = join_client_via_snapshot(&mut server, handle_a, segment_id);

    // Batch 1: AddFactory. Capture the server-allocated handle from
    // the `SegmentMutationScheduled` broadcast so batch 2 can name it via
    // cross-batch ref.
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 10,
            segment_id,
            operations: vec![CoreSegmentOp::AddFactory {
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, cfg),
            }],
        },
    });
    let batch1_handle = outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: s, .. }
                if s.request_id == 10 =>
            {
                Some(s.handle)
            }
            _ => None,
        })
        .expect("batch 1 broadcast carries server-allocated handle");
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);

    // Let batch1 apply (so its handle enters Applied terminal state in
    // the server's handle_index). Drive ticks until the pending queue
    // drains.
    for _ in 0..6 {
        let tick_outputs = server.force_tick();
        dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
    }

    // Now submit batch 2 citing the applied handle via cross-batch ref.
    // The construction-time floor of 4 keeps batch2 pending for 4 ticks
    // after submit — enough for client B's late-join snapshot to
    // include it.
    let recipe = Recipe {
        input_requirements: vec![],
        output_products: vec![],
        fluid_inputs: vec![],
        fluid_outputs: vec![],
        research_contributions: vec![],
    };
    let outputs = server.process(ServerInput::ClientMutation {
        client: handle_a,
        request: SegmentMutationRequest {
            request_id: 11,
            segment_id,
            operations: vec![CoreSegmentOp::SetFactoryRecipe {
                factory: FactoryIdRef::pending_in_scheduled(batch1_handle, 0),
                recipe,
                ticks_per_cycle: 30,
            }],
        },
    });
    dispatch_to_client(&mut server, &outputs, handle_a, &mut client_a);

    // Client B late-joins now — after batch1 applied but with batch2
    // still pending. The snapshot must carry batch1's SegmentIdMappings so
    // client B can resolve batch2's cross-batch ref locally.
    let handle_b = ClientHandle(2);
    let mut client_b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Tick until batch2 applies on every participant. State_hash must
    // converge — pre-fix, client B would fail resolution and diverge.
    for _ in 0..25 {
        let tick_outputs = server.force_tick();
        dispatch_to_client(&mut server, &tick_outputs, handle_a, &mut client_a);
        dispatch_to_client(&mut server, &tick_outputs, handle_b, &mut client_b);
        let server_hash = server.spatial().state_hash(server.universe());
        let a_hash = client_a.spatial().state_hash(client_a.universe());
        let b_hash = client_b.spatial().state_hash(client_b.universe());
        assert_eq!(a_hash, server_hash, "client A diverged post-late-join");
        assert_eq!(
            b_hash, server_hash,
            "client B diverged post-late-join (snapshot missing handle_id_mappings?)",
        );
    }
}

/// A full resync mid-construction-window rehydrates the
/// pending-construction registry from the bundle's
/// `pending_segment_mutations`: the originator's ghost previews
/// survive the resync (wholesale-cleared by the context apply,
/// re-pushed by the bundle install) bound to the reshipped handle, and
/// still tear down at apply time. A non-originating client's resync
/// must NOT rehydrate them (origin filter — its bundle carries the
/// same pending mutation).
#[test]
fn full_resync_rehydrates_pending_constructions() {
    use factory_client::pending_constructions::ConstructionSpec;

    // 4-tick apply-latency floor keeps the construction pending across
    // the mid-window resync.
    let mut h = TestHarness::with_min_apply_latency(2, 4);
    // Strict origin matching, as in production networked sessions.
    for (handle, client) in &mut h.clients {
        client.set_client_id(factory_protocol::ClientId(handle.0));
    }

    // Submit through the client's WorldMutator (not the harness's raw
    // `submit_mutation`) so the registry captures at submit time.
    let segment_id = h.segment_id;
    let cfg = h.cfg;
    let handle_a = h.clients[0].0;
    let ack = h.clients[0]
        .1
        .world_mut(WorldId(0))
        .unwrap()
        .mutations()
        .request_segment(
            segment_id,
            vec![SegmentOp::AddStorage {
                spec: StorageSpec::new(500, cfg),
            }],
        )
        .unwrap();
    let request_id = ack.request_id;
    for output in ack.outputs {
        if let ClientOutput::SendSegmentMutationRequest(request) = output {
            let server_outputs = h.server.process(ServerInput::ClientMutation {
                client: handle_a,
                request,
            });
            h.dispatch_server_outputs(&server_outputs);
        }
    }

    // Pre-resync: A has the preview, bound to the broadcast handle;
    // B (non-originator) has nothing.
    let bound_handle = {
        let registry = h.clients[0].1.services().pending_constructions();
        assert_eq!(registry.len(), 1, "A captured the Add at submit");
        let entry = registry.iter().next().unwrap();
        entry.handle.expect("scheduled broadcast bound the handle")
    };
    assert!(h.clients[1].1.services().pending_constructions().is_empty());

    // A couple of in-window ticks so the resync cuts at a non-zero
    // tick (apply is at tick 4).
    for _ in 0..2 {
        h.tick();
    }

    // Both clients resync mid-window.
    for client_index in 0..2 {
        let client_handle = h.clients[client_index].0;
        let resync_outputs = h.server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: h.server.current_tick(),
            local_checksum: Some(0xDEADBEEF),
            world_subset: None,
        });
        h.dispatch_server_outputs(&resync_outputs);
        let current = h.server.current_tick();
        let _ = h.server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: current,
        });
    }

    {
        let registry = h.clients[0].1.services().pending_constructions();
        assert_eq!(registry.len(), 1, "A's preview rehydrated from the bundle");
        let entry = registry.iter().next().unwrap();
        assert_eq!(entry.key.request_id, request_id);
        assert_eq!(entry.key.op_index, 0);
        assert_eq!(entry.segment_id, segment_id);
        assert_eq!(
            entry.handle,
            Some(bound_handle),
            "handle bound directly from the reshipped entry",
        );
        assert!(matches!(entry.spec, ConstructionSpec::Storage(_)));
    }
    assert!(
        h.clients[1].1.services().pending_constructions().is_empty(),
        "non-originating client must not rehydrate another client's preview",
    );

    // The rehydrated entry still follows the normal lifecycle: the
    // apply broadcast tears it down.
    for _ in 0..4 {
        h.tick();
    }
    assert!(
        h.clients[0].1.services().pending_constructions().is_empty(),
        "rehydrated preview drops at apply time",
    );
    assert_eq!(h.server_storage_count(), 2);
    assert_eq!(h.client_storage_count(0), 2);
    assert_eq!(h.client_storage_count(1), 2);
}

// =============================================================================
// Render-overlay prediction integration tests
//
// These exercise the end-to-end overlay flow:
//   1. Caller submits via `request_segment` — the overlay pre-computes
//      a predicted result against the cache.
//   2. Server schedules + applies; broadcast `AppliedSegmentMutation` carries
//      the authoritative `op_results`.
//   3. Client reconciles: match → silent drop; mismatch →
//      `PendingResultMismatch`; failure → `PendingOpFailedAtApply`.
//
// Coverage: round-trip, in-batch composition, cross-batch composition,
// unobserved-storage fallback, queue-cap rejection, two-client
// authoritative race / mismatch, snapshot-resync clears overlay,
// determinism (overlay must not perturb `state_hash`).
// =============================================================================

mod overlay_prediction {
    use super::*;
    use factory_client::WorldMutationError;
    use factory_client::overlay::OpPrediction;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::StorageIdRef;
    use factory_types::{ItemType, WorldId};

    const ITEM_X: ItemType = 7;
    const WORLD: WorldId = WorldId(0);

    /// Build an overlay-test harness with a chest pre-seeded with
    /// `items_in_chest` of `ITEM_X`. Bypasses `TestHarness::new`'s
    /// fixed empty-chest setup so prediction tests can exercise the
    /// non-empty pull path.
    pub(super) fn build_seeded_harness(num_clients: usize, items_in_chest: u16) -> TestHarness {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Pre-seed the chest. `storage_with_items` writes
        // `Stack::new(item, quantity)` even when quantity == 0,
        // creating a pathological occupied-with-0-items slot. Use
        // `.storage(...)` for the empty case.
        let segment_builder = if items_in_chest == 0 {
            SegmentBuilder::new().storage(100, cfg)
        } else {
            SegmentBuilder::new().storage_with_items(cfg, ITEM_X, items_in_chest)
        };
        let segment = segment_builder.build_for_world(&universe, world);
        let segment_id = universe.add_segment(world, segment).unwrap();

        let mut server = DedicatedServer::new(universe);

        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);
            register_client(&mut server, handle, &[WorldId(0)]);

            let mut client = NetworkedClient::new_standalone();
            client.add_slot_limit_config(SlotLimitConfig::unlimited());
            // Set the client id so the multi-client `SegmentMutationScheduled`
            // filter in `handle_segment_mutation_scheduled_inner` can match by
            // origin strictly. Without this, every `Client(_)` origin
            // is treated as "ours" (the listen-host fallback), which
            // causes cross-client `request_id=0` broadcasts to bind
            // the wrong handle on this client's overlay.
            client.set_client_id(factory_protocol::ClientId(handle.0));
            let client_seg_builder = if items_in_chest == 0 {
                SegmentBuilder::new().storage(100, cfg)
            } else {
                SegmentBuilder::new().storage_with_items(cfg, ITEM_X, items_in_chest)
            };
            let client_segment = client_seg_builder.build_for_world(client.universe(), WORLD);
            client
                .world_mut(WORLD)
                .unwrap()
                .insert_segment(segment_id, client_segment)
                .unwrap();
            clients.push((handle, client));
        }

        TestHarness {
            server,
            clients,
            segment_id,
            cfg,
            power_node: factory_types::PowerNodeRef::new(WORLD, factory_types::PowerNodeId::new(0)),
            next_request_id: 0,
        }
    }

    /// Submit a wire-shaped `SegmentOp::StoragePull` through the
    /// client's render-overlay submission path, dispatch the
    /// resulting `SendSegmentMutationRequest` to the server, and return
    /// the assigned request_id alongside the predictions slice.
    pub(super) fn submit_predicted_pull(
        h: &mut TestHarness,
        client_index: usize,
        max_stacks: u32,
        stack_size: u16,
    ) -> (u64, Vec<Option<OpPrediction>>) {
        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[client_index];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![SegmentOp::StoragePull {
                    storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
                    max_stacks,
                    stack_size,
                }],
            )
            .unwrap();
        let request_id = ack.request_id;
        let predictions = ack.predictions;
        // Forward the SendSegmentMutationRequest envelope to the server.
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        (request_id, predictions)
    }

    /// Mark the harness's chest as observed on `client_index`. Required
    /// before the overlay can predict against the cached state.
    pub(super) fn observe_chest(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_storage(segment, StorageId::new(0));
    }

    /// Run one tick and return every output for every client. Used
    /// when several clients need to observe the same tick (e.g.
    /// race tests where both win/loser clients must see the
    /// AppliedMutations from the same tick advance — running
    /// `force_tick` once per client would advance the server N
    /// times and deliver each apply only on its first tick).
    pub(super) fn tick_and_collect_all(
        h: &mut TestHarness,
    ) -> Vec<(ClientHandle, Vec<ClientOutput>)> {
        let server_outputs = h.server.force_tick();
        let client_outputs = h.dispatch_server_outputs(&server_outputs);
        h.forward_client_acks(&client_outputs);
        client_outputs
    }

    /// Convenience: filter `tick_and_collect_all` to one client.
    pub(super) fn outputs_for(
        all: &[(ClientHandle, Vec<ClientOutput>)],
        target: ClientHandle,
    ) -> Vec<ClientOutput> {
        all.iter()
            .filter(|(h, _)| *h == target)
            .flat_map(|(_, outs)| outs.iter().cloned())
            .collect()
    }

    /// Single-client round-trip: predicted result matches the
    /// authoritative `OpResult::StoragePull`; overlay silently
    /// drops; no `PendingResultMismatch` event fires.
    #[test]
    fn round_trip_matches_authoritative_silently_drops_overlay() {
        let mut h = build_seeded_harness(1, 50);
        observe_chest(&mut h, 0);

        let (_request_id, predictions) = submit_predicted_pull(&mut h, 0, 2, 10);

        // Prediction: 2 stacks of (ITEM_X, 10).
        match &predictions[0] {
            Some(OpPrediction::StoragePull(stacks)) => {
                assert_eq!(stacks.len(), 2);
                assert_eq!(stacks[0].item_type, ITEM_X);
                assert_eq!(stacks[0].item_count, 10);
            }
            other => panic!("expected Predicted, got {other:?}"),
        }

        // Overlay should have one entry.
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            1,
            "submit should register one overlay entry"
        );

        // Tick to scheduled apply tick.
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);

        // Reconciliation must drop the overlay entry.
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            0,
            "successful match must drop the overlay entry"
        );
        // No PendingResultMismatch / PendingOpFailedAtApply.
        let mismatches = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(mismatches, 0, "match should not emit PendingResultMismatch");
        let failures = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingOpFailedAtApply { .. }))
            .count();
        assert_eq!(failures, 0, "no failures expected");
    }

    /// In-batch composition: two pulls in one `request_segment` call;
    /// `predictions[1]` must reflect the post-state of `predictions[0]`.
    #[test]
    fn in_batch_composition_second_pull_sees_first_post_state() {
        let mut h = build_seeded_harness(1, 35);
        observe_chest(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    SegmentOp::StoragePull {
                        storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
                        max_stacks: 2,
                        stack_size: 10,
                    },
                    SegmentOp::StoragePull {
                        storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
                        max_stacks: 2,
                        stack_size: 10,
                    },
                ],
            )
            .unwrap();

        // First pull: 2 stacks of 10 (35 → 15 remaining).
        match &ack.predictions[0] {
            Some(OpPrediction::StoragePull(s)) => {
                assert_eq!(s.iter().map(|x| x.item_count as u32).sum::<u32>(), 20);
            }
            other => panic!("expected Predicted for op 0, got {other:?}"),
        }
        // Second pull: should see post-state (15 items left). Pulls
        // 1 stack of 10 + 1 stack of 5.
        match &ack.predictions[1] {
            Some(OpPrediction::StoragePull(s)) => {
                let total: u32 = s.iter().map(|x| x.item_count as u32).sum();
                assert_eq!(
                    total, 15,
                    "second pull should see post-first-pull state (35 - 20 = 15)",
                );
            }
            other => panic!("expected Predicted for op 1, got {other:?}"),
        }

        // Forward to server, tick, reconcile.
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            0,
            "both entries should drop after authoritative apply",
        );
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// Cross-batch composition: two separate `request_segment` calls
    /// before either applies; the second's prediction must see the
    /// first's predicted post-state.
    #[test]
    fn cross_batch_composition_second_request_sees_first_post_state() {
        let mut h = build_seeded_harness(1, 50);
        observe_chest(&mut h, 0);

        let (_, predictions_a) = submit_predicted_pull(&mut h, 0, 2, 10);
        // First request predicts 20 pulled.
        match &predictions_a[0] {
            Some(OpPrediction::StoragePull(s)) => {
                assert_eq!(s.iter().map(|x| x.item_count as u32).sum::<u32>(), 20);
            }
            other => panic!("expected Predicted, got {other:?}"),
        }

        // Submit second request before the first applies. Should
        // see 30 remaining.
        let (_, predictions_b) = submit_predicted_pull(&mut h, 0, 2, 10);
        match &predictions_b[0] {
            Some(OpPrediction::StoragePull(s)) => {
                let total: u32 = s.iter().map(|x| x.item_count as u32).sum();
                assert_eq!(
                    total, 20,
                    "second prediction should see post-first state (50 - 20 = 30, pull 20)",
                );
            }
            other => panic!("expected Predicted, got {other:?}"),
        }

        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 2);

        // Tick — both apply on same tick.
        // min_apply_latency floor is 3: both ops submitted at tick 0 apply on
        // the 3rd tick. Advance the two lead-in ticks (no apply yet), then
        // capture the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let _ = tick_and_collect_all(&mut h);
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Unobserved storage: cache miss → no overlay entry, no
    /// per-op event. `predictions[0]` is `None` (treated identically
    /// to a non-overlayable op). The request still ships and the
    /// authoritative result lands via `AppliedSegmentMutation.op_results`;
    /// embedder picks up the new state through the cache resync.
    #[test]
    fn unobserved_storage_skips_overlay_request_still_ships() {
        let mut h = build_seeded_harness(1, 25);
        // NOTE: deliberately do NOT call observe_chest.

        let (_, predictions) = submit_predicted_pull(&mut h, 0, 1, 64);
        assert!(
            predictions[0].is_none(),
            "unobserved storage should skip overlay tracking, got {:?}",
            predictions[0],
        );

        // No overlay entry means the queue stays empty even before tick.
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);

        // Tick. No PendingResultMismatch fires — there was no entry
        // to reconcile.
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        let mismatch_count = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatch_count, 0,
            "unobserved → no overlay entry → no per-op mismatch event",
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Queue-cap rejection: filling the overlay to capacity causes
    /// the next submission to fail with `OverlayQueueFull`. Nothing
    /// hits the wire.
    #[test]
    fn queue_full_rejects_submission_without_wire_envelope() {
        let mut h = build_seeded_harness(1, 50);
        observe_chest(&mut h, 0);
        // Lower the cap so we don't have to issue 256 submissions.
        h.clients[0].1.services_mut().overlay_mut().set_capacity(2);

        // Two successful submissions fill the cap.
        let _ = submit_predicted_pull(&mut h, 0, 1, 10);
        let _ = submit_predicted_pull(&mut h, 0, 1, 10);
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 2);

        // Third should reject. Don't go through the helper (which
        // unwraps); call request_segment directly to inspect Err.
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[0];
        let result = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![SegmentOp::StoragePull {
                    storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
                    max_stacks: 1,
                    stack_size: 10,
                }],
            );
        match result {
            Err(WorldMutationError::OverlayQueueFull {
                current,
                cap,
                attempted,
            }) => {
                assert_eq!(current, 2);
                assert_eq!(cap, 2);
                assert_eq!(attempted, 1);
            }
            other => panic!("expected OverlayQueueFull, got {other:?}"),
        }
        // Overlay unchanged (cap rejection is transactional).
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 2);
    }

    /// Two-client mismatch: both clients predict pulling 1 stack
    /// from a chest that only holds 1 stack of items. The lockstep
    /// apply order on the server determines who wins; the loser's
    /// overlay drops with a `PendingResultMismatch`.
    #[test]
    fn two_clients_racing_a_single_stack_loser_emits_mismatch() {
        // Single 64-item stack — both will predict pulling all 64.
        let mut h = build_seeded_harness(2, 64);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        let (_, p_a) = submit_predicted_pull(&mut h, 0, 1, 64);
        let (_, p_b) = submit_predicted_pull(&mut h, 1, 1, 64);
        // Both predict 64 (each independently sees the cache as full).
        for (label, pred) in [("a", &p_a[0]), ("b", &p_b[0])] {
            match pred {
                Some(OpPrediction::StoragePull(s)) => {
                    let total: u32 = s.iter().map(|x| x.item_count as u32).sum();
                    assert_eq!(total, 64, "client {label} should predict pulling all 64");
                }
                other => panic!("client {label}: expected Predicted, got {other:?}"),
            }
        }

        // Tick — server applies both at the same apply tick. The
        // first one (in apply order) gets all 64; the second gets
        // an empty result. Drive the tick once, then split outputs
        // per client (running tick once per client would advance
        // the server N times and only deliver applies on the first).
        let handle_a = h.clients[0].0;
        let handle_b = h.clients[1].0;
        // `StoragePull` is an Immediate-lane op: ops submitted at
        // tick 0 apply at tick 0 + IMMEDIATE_APPLY_LATENCY (1), so the apply (and
        // the loser's mismatch) lands on the first tick — no lead-in ticks.
        let all = tick_and_collect_all(&mut h);
        let outputs_a = outputs_for(&all, handle_a);
        let outputs_b = outputs_for(&all, handle_b);
        let mismatches_a = outputs_a
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        let mismatches_b = outputs_b
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        // Exactly one mismatch — whoever lost the race.
        assert_eq!(
            mismatches_a + mismatches_b,
            1,
            "exactly one client should see PendingResultMismatch, got a={mismatches_a} b={mismatches_b}",
        );
        // Both overlays drained.
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
        assert_eq!(h.clients[1].1.services().overlay().pending_count(), 0);
    }

    /// Determinism: overlay activity must not perturb the lockstep
    /// `state_hash`. Two clients submit pulls; after apply, server +
    /// both clients hash identically.
    #[test]
    fn overlay_active_state_hash_matches_across_server_and_clients() {
        let mut h = build_seeded_harness(2, 50);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        let _ = submit_predicted_pull(&mut h, 0, 1, 10);
        let _ = submit_predicted_pull(&mut h, 1, 1, 10);
        // Tick a few times to ensure all in-flight ops apply.
        for _ in 0..3 {
            let server_outputs = h.server.force_tick();
            let client_outputs = h.dispatch_server_outputs(&server_outputs);
            h.forward_client_acks(&client_outputs);
        }

        let server_hash = h.server.spatial().state_hash(h.server.universe());
        let a_hash = h.clients[0]
            .1
            .spatial()
            .state_hash(h.clients[0].1.universe());
        let b_hash = h.clients[1]
            .1
            .spatial()
            .state_hash(h.clients[1].1.universe());
        assert_eq!(
            a_hash, server_hash,
            "client A must hash identically to server (overlay must be sim-invisible)",
        );
        assert_eq!(
            b_hash, server_hash,
            "client B must hash identically to server"
        );
    }

    /// A full resync stream (`SendUniverseContext` +
    /// `SendWorldSnapshot` + `ResyncComplete`) clears in-flight
    /// overlay predictions. The
    /// mechanism is `handle_universe_context_inner` (wholesale
    /// clear) + `apply_world_snapshot_bundle_immediate_inner`
    /// (segment-scoped clear). Either of those paths runs in this
    /// test — the universe-context handler clears first, so the
    /// per-world clear is a redundant safety net here.
    #[test]
    fn full_resync_clears_overlay() {
        let mut h = build_seeded_harness(1, 50);
        observe_chest(&mut h, 0);

        let _ = submit_predicted_pull(&mut h, 0, 2, 10);
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            1,
            "submit should register one overlay entry before resync",
        );

        // Run a few ticks so the server has a non-zero current_tick;
        // the resync stream snapshots at the current tick.
        for _ in 0..3 {
            let outs = h.server.force_tick();
            let _ = h.dispatch_server_outputs(&outs);
        }

        let handle = h.clients[0].0;
        let resync_outputs = h.server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: h.server.current_tick(),
            local_checksum: Some(0xDEADBEEF),
            world_subset: None,
        });
        // Dispatch the resync stream to the client. The harness
        // applies SendUniverseContext (which wholesale-clears the
        // overlay) + SendWorldSnapshot (per-segment clear) +
        // ResyncComplete.
        let _ = h.dispatch_server_outputs(&resync_outputs);

        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            0,
            "overlay must be empty after a full resync — the stale prediction \
             against the pre-snapshot universe cannot survive",
        );
    }
}

// =============================================================================
// Storage write ops overlay (set / take / move / split / push)
//
// Reuses the prediction harness via `super::overlay_prediction::*` (build_seeded_harness,
// observe_chest, tick_and_collect_all, outputs_for). Each test exercises
// one or more `SegmentOp::Storage*` variants through the full overlay
// pipeline and asserts predicted == authoritative + overlay drops.
// =============================================================================

mod overlay_storage_ops {
    use super::overlay_prediction::{
        build_seeded_harness, observe_chest, outputs_for, tick_and_collect_all,
    };
    use super::*;
    use factory_client::overlay::OpPrediction;
    use factory_core::logistics::Stack;
    use factory_core::world::StorageIdRef;
    use factory_types::{ItemType, WorldId};

    const ITEM_X: ItemType = 7;
    const ITEM_Y: ItemType = 8;
    const WORLD: WorldId = WorldId(0);

    /// Submit a single-op `request_segment` with `op` and dispatch
    /// the resulting `SendSegmentMutationRequest` to the server. Returns
    /// `(request_id, predictions)`.
    fn submit_one_op(
        h: &mut TestHarness,
        client_index: usize,
        op: SegmentOp,
    ) -> (u64, Vec<Option<OpPrediction>>) {
        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[client_index];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(segment, vec![op])
            .unwrap();
        let request_id = ack.request_id;
        let predictions = ack.predictions;
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        (request_id, predictions)
    }

    /// Helper: storage_id_ref for the harness's only chest.
    fn chest_ref() -> StorageIdRef {
        StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO)
    }

    /// `set_slot` on an empty slot: predicted None, auth None, no
    /// mismatch.
    #[test]
    fn set_slot_empty_target_round_trip() {
        let mut h = build_seeded_harness(1, 0);
        observe_chest(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSetSlot {
                storage: chest_ref(),
                index: 5,
                stack: Stack::new(ITEM_X, 20),
            },
        );
        assert!(matches!(
            &predictions[0],
            Some(OpPrediction::StorageSetSlot(None)),
        ));
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// `take_slot` on a populated slot: predicted Some(stack), auth
    /// Some(stack), no mismatch.
    #[test]
    fn take_slot_populated_round_trip() {
        let mut h = build_seeded_harness(1, 30);
        observe_chest(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageTakeSlot {
                storage: chest_ref(),
                index: 0,
            },
        );
        match &predictions[0] {
            Some(OpPrediction::StorageTakeSlot(Some(s))) => {
                assert_eq!(s.item_type, ITEM_X);
                assert_eq!(s.item_count, 30);
            }
            other => panic!("expected Predicted(Some(...)), got {other:?}"),
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// `move_stack` swap of two different-typed slots: predicted
    /// matches authoritative.
    #[test]
    fn move_stack_swap_round_trip() {
        let mut h = build_seeded_harness(1, 40);
        observe_chest(&mut h, 0);
        // Pre-state: slot 0 = ITEM_X(40). Drop a different-type stack
        // at slot 1 via the new queued path.
        submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSetSlot {
                storage: chest_ref(),
                index: 1,
                stack: Stack::new(ITEM_Y, 10),
            },
        );
        let _ = tick_and_collect_all(&mut h);
        // Now move slot 0 → slot 1 — different-type swap.
        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageMoveStack {
                storage: chest_ref(),
                from: 0,
                to: 1,
            },
        );
        // After swap: source (slot 0) holds the previously-at-target
        // ITEM_Y(10).
        match &predictions[0] {
            Some(OpPrediction::StorageMoveStack(Some(s))) => {
                assert_eq!(s.item_type, ITEM_Y);
                assert_eq!(s.item_count, 10);
            }
            other => panic!("expected Predicted(Some(swap)), got {other:?}"),
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// `split_stack` into an empty slot: no overflow.
    #[test]
    fn split_stack_to_empty_round_trip() {
        let mut h = build_seeded_harness(1, 30);
        observe_chest(&mut h, 0);
        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSplitStack {
                storage: chest_ref(),
                from: 0,
                count: 10,
                to: 5,
            },
        );
        assert!(matches!(
            &predictions[0],
            Some(OpPrediction::StorageSplitStack(None)),
        ));
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// `push_stacks` against an empty chest: no leftover.
    #[test]
    fn push_stacks_empty_target_round_trip() {
        let mut h = build_seeded_harness(1, 0);
        observe_chest(&mut h, 0);
        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StoragePushStacks {
                storage: chest_ref(),
                stacks: vec![Stack::new(ITEM_X, 20), Stack::new(ITEM_Y, 30)],
            },
        );
        match &predictions[0] {
            Some(OpPrediction::StoragePushStacks(left)) => {
                assert!(left.is_empty(), "100-cap chest fits 20+30 easily");
            }
            other => panic!("expected Predicted(empty leftover), got {other:?}"),
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// In-batch same-kind composition: a single `request_segment`
    /// with two `set_slot` ops on the same slot. predictions[1]
    /// sees the post-predictions[0] state (slot 0 holds ITEM_X
    /// from op 0; op 1 swaps in ITEM_Y, so its displaced stack
    /// is the ITEM_X put there by op 0). Wire order = apply order
    /// for the consolidated storage_item_ops bin.
    #[test]
    fn in_batch_same_kind_composition_chains_correctly() {
        let mut h = build_seeded_harness(1, 0);
        observe_chest(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    // Op 0: place ITEM_X(20) at empty slot 0 → returns None.
                    SegmentOp::StorageSetSlot {
                        storage: chest_ref(),
                        index: 0,
                        stack: Stack::new(ITEM_X, 20),
                    },
                    // Op 1: place ITEM_Y(15) at slot 0 (now holds ITEM_X)
                    // → different-type swap → returns Some(ITEM_X(20)).
                    SegmentOp::StorageSetSlot {
                        storage: chest_ref(),
                        index: 0,
                        stack: Stack::new(ITEM_Y, 15),
                    },
                ],
            )
            .unwrap();

        // Validate predictions chain.
        assert!(matches!(
            &ack.predictions[0],
            Some(OpPrediction::StorageSetSlot(None)),
        ));
        match &ack.predictions[1] {
            Some(OpPrediction::StorageSetSlot(Some(s))) => {
                assert_eq!(s.item_type, ITEM_X);
                assert_eq!(s.item_count, 20);
            }
            other => panic!("expected swap displacing ITEM_X(20), got {other:?}"),
        }

        // Forward to server, tick, ensure both ops match.
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        let mismatches: Vec<_> = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .collect();
        if !mismatches.is_empty() {
            eprintln!("mismatches: {:#?}", mismatches);
        }
        assert_eq!(
            mismatches.len(),
            0,
            "both in-batch predictions should match authoritative",
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Mixed-kind in-batch ops apply in **wire order** within the
    /// consolidated `storage_item_ops` bin. Submit
    /// `[push, set_slot]` — server applies push first, then
    /// set_slot. predictions[0] = empty leftover; predictions[1] =
    /// the displaced ITEM_X(30) (different-type swap).
    #[test]
    fn in_batch_mixed_kinds_apply_in_wire_order() {
        let mut h = build_seeded_harness(1, 0);
        observe_chest(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    // Wire op 0: push 30 of ITEM_X.
                    SegmentOp::StoragePushStacks {
                        storage: chest_ref(),
                        stacks: vec![Stack::new(ITEM_X, 30)],
                    },
                    // Wire op 1: set slot 0 to ITEM_Y(5). After op 0,
                    // slot 0 has ITEM_X(30) — different-type swap →
                    // returns Some(ITEM_X(30)).
                    SegmentOp::StorageSetSlot {
                        storage: chest_ref(),
                        index: 0,
                        stack: Stack::new(ITEM_Y, 5),
                    },
                ],
            )
            .unwrap();

        // Predictions follow wire order via the consolidated
        // `storage_item_ops` bin in `categorize_operations`.
        assert!(matches!(
            &ack.predictions[0],
            Some(OpPrediction::StoragePushStacks(left))
                if left.is_empty()
        ));
        match &ack.predictions[1] {
            Some(OpPrediction::StorageSetSlot(Some(s))) => {
                assert_eq!(s.item_type, ITEM_X);
                assert_eq!(s.item_count, 30);
            }
            other => panic!("expected swap displacing ITEM_X(30), got {other:?}"),
        }

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "wire-ordered predictions should match authoritative apply",
        );
    }

    /// Two-client mismatch race: both clients predict a `take_slot`
    /// from a chest with one stack. The first to apply gets the
    /// stack; the second predicts wrong.
    #[test]
    fn two_clients_racing_take_slot_loser_emits_mismatch() {
        let mut h = build_seeded_harness(2, 50);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        let (_, p_a) = submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageTakeSlot {
                storage: chest_ref(),
                index: 0,
            },
        );
        let (_, p_b) = submit_one_op(
            &mut h,
            1,
            SegmentOp::StorageTakeSlot {
                storage: chest_ref(),
                index: 0,
            },
        );
        // Both predict Some(ITEM_X(50)).
        for (label, pred) in [("a", &p_a[0]), ("b", &p_b[0])] {
            match pred {
                Some(OpPrediction::StorageTakeSlot(Some(s))) => {
                    assert_eq!(s.item_count, 50, "client {label} should predict full take");
                }
                other => panic!("client {label}: expected Predicted(Some), got {other:?}"),
            }
        }

        let handle_a = h.clients[0].0;
        let handle_b = h.clients[1].0;
        // min_apply_latency floor is 3: ops submitted at tick 0 apply on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs_a = outputs_for(&all, handle_a);
        let outputs_b = outputs_for(&all, handle_b);
        let mismatches_a = outputs_a
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        let mismatches_b = outputs_b
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatches_a + mismatches_b,
            1,
            "exactly one client should see PendingResultMismatch (loser of apply-order race), got a={mismatches_a} b={mismatches_b}",
        );
    }

    /// Determinism: a mixed workload of write ops + pulls across 2
    /// clients leaves server + both clients with byte-identical
    /// `state_hash`. `overlay_prediction`'s overlay-active determinism
    /// test extended to the storage write ops.
    #[test]
    fn mixed_write_workload_state_hash_matches_across_participants() {
        let mut h = build_seeded_harness(2, 60);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        // Client 0: set + push.
        submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSetSlot {
                storage: chest_ref(),
                index: 5,
                stack: Stack::new(ITEM_Y, 12),
            },
        );
        submit_one_op(
            &mut h,
            0,
            SegmentOp::StoragePushStacks {
                storage: chest_ref(),
                stacks: vec![Stack::new(ITEM_X, 10)],
            },
        );
        // Client 1: take + move.
        submit_one_op(
            &mut h,
            1,
            SegmentOp::StorageTakeSlot {
                storage: chest_ref(),
                index: 0,
            },
        );
        submit_one_op(
            &mut h,
            1,
            SegmentOp::StorageMoveStack {
                storage: chest_ref(),
                from: 5,
                to: 6,
            },
        );

        for _ in 0..3 {
            let server_outputs = h.server.force_tick();
            let client_outputs = h.dispatch_server_outputs(&server_outputs);
            h.forward_client_acks(&client_outputs);
        }

        let server_hash = h.server.spatial().state_hash(h.server.universe());
        let a_hash = h.clients[0]
            .1
            .spatial()
            .state_hash(h.clients[0].1.universe());
        let b_hash = h.clients[1]
            .1
            .spatial()
            .state_hash(h.clients[1].1.universe());
        assert_eq!(
            a_hash, server_hash,
            "client A must hash identically to server (overlay must be sim-invisible)"
        );
        assert_eq!(
            b_hash, server_hash,
            "client B must hash identically to server"
        );
    }
}

// =============================================================================
// Overlay coverage for the 2 factory connection-buffer item ops
// (`factory_buffer_push`, `factory_buffer_pull`). Mirrors overlay_storage_ops's
// shape: round-trip per op, in-batch composition, in-batch mixed-kind
// across bins (storage_item_ops vs factory_buffer_item_ops), unobserved
// factory, 2-client mismatch on a near-full output buffer, determinism
// with a mixed factory-buffer + storage workload.
// =============================================================================

mod overlay_connection_buffer_ops {
    use super::*;
    use factory_client::FactoryBufferPort;
    use factory_client::overlay::OpPrediction;
    use factory_core::logistics::Stack;
    use factory_core::world::{FactoryIdRef, StorageIdRef};
    use factory_types::{FactoryId, ItemType, WorldId};

    const ITEM_X: ItemType = 7;
    const WORLD: WorldId = WorldId(0);

    /// Build a harness with a single processor factory (ITEM_X →
    /// ITEM_X) and a chest. Both sides (server + each client) must
    /// build identical segments — the lockstep contract requires byte-
    /// equal world state across participants.
    fn build_harness_with_factory(num_clients: usize) -> TestHarness {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(100));

        let segment_builder = SegmentBuilder::new()
            .factory(
                FactoryBuilder::processor(vec![(ITEM_X, 1)], vec![(ITEM_X, 1)], 5)
                    .with_slot_limit_config(cfg),
            )
            .storage(100, cfg);
        let segment = segment_builder.build_for_world(&universe, world);
        let segment_id = universe.add_segment(world, segment).unwrap();

        let mut server = DedicatedServer::new(universe);

        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);
            register_client(&mut server, handle, &[WorldId(0)]);

            let mut client = NetworkedClient::new_standalone();
            client.add_slot_limit_config(SlotLimitConfig::new(100));
            client.set_client_id(factory_protocol::ClientId(handle.0));
            let client_seg = SegmentBuilder::new()
                .factory(
                    FactoryBuilder::processor(vec![(ITEM_X, 1)], vec![(ITEM_X, 1)], 5)
                        .with_slot_limit_config(cfg),
                )
                .storage(100, cfg)
                .build_for_world(client.universe(), WORLD);
            client
                .world_mut(WORLD)
                .unwrap()
                .insert_segment(segment_id, client_seg)
                .unwrap();
            clients.push((handle, client));
        }

        TestHarness {
            server,
            clients,
            segment_id,
            cfg,
            power_node: factory_types::PowerNodeRef::new(WORLD, factory_types::PowerNodeId::new(0)),
            next_request_id: 0,
        }
    }

    /// The factory ID added by `build_harness_with_factory` is always
    /// FactoryId(0) on the first add (segment is otherwise empty of
    /// factories). Generation 0 — never removed in these tests.
    fn factory_ref_external() -> FactoryIdRef {
        FactoryIdRef::existing(FactoryId::new(0), FactoryGeneration::ZERO)
    }

    /// Storage ID 0 (the chest) at generation 0.
    fn chest_ref() -> StorageIdRef {
        StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO)
    }

    /// Mark the harness's factory as observed on `client_index`.
    /// Required before the overlay can predict against the cached
    /// per-port `BufferSlotInfo`.
    fn observe_factory(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_factory(segment, FactoryId::new(0));
    }

    /// Mark the harness's chest as observed (mirrors overlay_prediction's
    /// helper but local to this module's harness).
    fn observe_chest(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_storage(segment, StorageId::new(0));
    }

    /// Submit a single op through the overlay submission path,
    /// dispatch the resulting `SendSegmentMutationRequest` to the server,
    /// and return `(request_id, predictions)`.
    fn submit_one_op(
        h: &mut TestHarness,
        client_index: usize,
        op: SegmentOp,
    ) -> (u64, Vec<Option<OpPrediction>>) {
        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[client_index];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(segment, vec![op])
            .unwrap();
        let request_id = ack.request_id;
        let predictions = ack.predictions;
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        (request_id, predictions)
    }

    /// Run one tick across the harness and collect every client's
    /// outputs in a single pass. Mirror of overlay_prediction's
    /// `tick_and_collect_all`.
    fn tick_and_collect_all(h: &mut TestHarness) -> Vec<(ClientHandle, Vec<ClientOutput>)> {
        let server_outputs = h.server.force_tick();
        let client_outputs = h.dispatch_server_outputs(&server_outputs);
        h.forward_client_acks(&client_outputs);
        client_outputs
    }

    fn outputs_for(
        all: &[(ClientHandle, Vec<ClientOutput>)],
        target: ClientHandle,
    ) -> Vec<ClientOutput> {
        all.iter()
            .filter(|(h, _)| *h == target)
            .flat_map(|(_, outs)| outs.iter().cloned())
            .collect()
    }

    /// `factory_buffer_push` round-trip: predicted leftover matches
    /// authoritative; overlay drops; no mismatch.
    #[test]
    fn factory_buffer_push_round_trip() {
        let mut h = build_harness_with_factory(1);
        observe_factory(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 4),
            },
        );
        // Predicted leftover = 0 (4 fits in a 100-cap input buffer).
        match &predictions[0] {
            Some(OpPrediction::FactoryBufferPush(leftover)) => assert_eq!(*leftover, 0),
            other => panic!("expected Predicted(0), got {other:?}"),
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "predicted match should not emit mismatch"
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// `factory_buffer_pull` round-trip on an empty buffer: predicted
    /// `None`, authoritative `None`, no mismatch.
    #[test]
    fn factory_buffer_pull_empty_round_trip() {
        let mut h = build_harness_with_factory(1);
        observe_factory(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::FactoryBufferPull {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                count: 5,
            },
        );
        assert!(matches!(
            &predictions[0],
            Some(OpPrediction::FactoryBufferPull(None)),
        ));
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// In-batch composition: a single `request_segment` with `[push,
    /// pull]` against the same `(factory, port)` domain. The pull's
    /// prediction must see the post-push state — so the predicted
    /// pulled stack equals the count we just pushed (capped at the
    /// pull's `count`).
    #[test]
    fn in_batch_push_then_pull_chains_correctly() {
        let mut h = build_harness_with_factory(1);
        observe_factory(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    SegmentOp::FactoryBufferPush {
                        factory: factory_ref_external(),
                        port: FactoryBufferPort::Input(0),
                        stack: Stack::new(ITEM_X, 6),
                    },
                    SegmentOp::FactoryBufferPull {
                        factory: factory_ref_external(),
                        port: FactoryBufferPort::Input(0),
                        count: 4,
                    },
                ],
            )
            .unwrap();

        // Push leftover 0; pull sees post-push state of 6 items, so
        // pulls 4 of ITEM_X.
        assert!(matches!(
            &ack.predictions[0],
            Some(OpPrediction::FactoryBufferPush(0)),
        ));
        match &ack.predictions[1] {
            Some(OpPrediction::FactoryBufferPull(Some(s))) => {
                assert_eq!(s.item_type, ITEM_X);
                assert_eq!(s.item_count, 4);
            }
            other => panic!("expected Predicted(Some(ITEM_X(4))), got {other:?}"),
        }

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "in-batch push-then-pull predictions must match authoritative"
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// In-batch mixed-kind across bins: storage_item_ops bin (kind=0)
    /// applies before factory_buffer_item_ops bin (kind=1). The two
    /// bins touch disjoint domains, so the predictions don't compose;
    /// they simply must each match their authoritative apply result
    /// after both bins land in the same tick.
    #[test]
    fn in_batch_mixed_kinds_across_bins_match_authoritative() {
        let mut h = build_harness_with_factory(1);
        observe_factory(&mut h, 0);
        observe_chest(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    // Bin: storage_item_ops (kind=0). Sets ITEM_X(20)
                    // at the empty chest's slot 0 — predicted None.
                    SegmentOp::StorageSetSlot {
                        storage: chest_ref(),
                        index: 0,
                        stack: Stack::new(ITEM_X, 20),
                    },
                    // Bin: factory_buffer_item_ops (kind=1). Push
                    // ITEM_X(3) into the factory's input port —
                    // predicted leftover 0.
                    SegmentOp::FactoryBufferPush {
                        factory: factory_ref_external(),
                        port: FactoryBufferPort::Input(0),
                        stack: Stack::new(ITEM_X, 3),
                    },
                ],
            )
            .unwrap();

        assert!(matches!(
            &ack.predictions[0],
            Some(OpPrediction::StorageSetSlot(None)),
        ));
        assert!(matches!(
            &ack.predictions[1],
            Some(OpPrediction::FactoryBufferPush(0)),
        ));

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "mixed-bin predictions must each match their bin's apply",
        );
    }

    /// Unobserved factory — cache miss → no overlay entry, no per-op
    /// event. Request still ships normally; mirrors the storage
    /// version (`unobserved_storage_skips_overlay_request_still_ships`).
    #[test]
    fn unobserved_factory_skips_overlay_request_still_ships() {
        let mut h = build_harness_with_factory(1);
        // No observe_factory call.

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 4),
            },
        );
        assert!(
            predictions[0].is_none(),
            "unobserved factory should skip overlay, got {:?}",
            predictions[0],
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        let mismatch_count = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatch_count, 0,
            "unobserved → no overlay entry → no per-op mismatch event",
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Cross-bin same-batch where the config bin invalidates the port
    /// the item-bin op was about to push to. The batch clears the recipe
    /// (so the resize is no longer blocked by `ResizeBelowActiveRecipe`)
    /// then resizes the input buffers to zero; the server applies both
    /// config ops (config bin runs before `factory_buffer_item_ops`)
    /// before the follow-up `FactoryBufferPush`, which then lands on a
    /// port that no longer resolves and silently early-returns without
    /// writing an `OpResult`.
    ///
    /// The render-side fold composes against the new state, so the push's
    /// submit-time prediction already anticipates the removed port (full
    /// stack leftover — no silent None). At apply the reconciler sees
    /// `(predicted = Some(FactoryBufferPush(_)), auth_slot = None)` and
    /// takes the warn+drop arm — no `PendingResultMismatch`, no
    /// `PendingOpFailedAtApply`, overlay queue empty post-tick. The two
    /// config-class ops (clear, resize) apply cleanly and drop silently.
    /// Locks down the warn+drop (rather than `debug_assert!`) handling.
    #[test]
    fn factory_buffer_push_against_resized_away_port_warn_drops_no_per_op_event() {
        let mut h = build_harness_with_factory(1);
        observe_factory(&mut h, 0);

        // One submission: clear the recipe, resize the buffers away, then
        // push at the now-removed port. Config ops precede the item op
        // both in wire order and in the server's apply order (config bin
        // before factory_buffer_item_ops; recipe ops apply in op-index
        // order, so clear precedes resize).
        let segment = h.segment_id;
        let (server_handle, client) = &mut h.clients[0];
        let server_handle = *server_handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    SegmentOp::ClearFactoryRecipe {
                        factory: factory_ref_external(),
                    },
                    SegmentOp::ResizeFactoryBuffers {
                        factory: factory_ref_external(),
                        target_inputs: 0,
                        target_outputs: 0,
                    },
                    SegmentOp::FactoryBufferPush {
                        factory: factory_ref_external(),
                        port: FactoryBufferPort::Input(0),
                        stack: Stack::new(ITEM_X, 4),
                    },
                ],
            )
            .unwrap();
        let predictions = ack.predictions;

        // Ops 0/1 (clear, resize) are config-class: tracked in the overlay
        // (so the projection composes against them) but carry no return
        // value, so their `predictions` slots are `None`.
        assert!(
            predictions[0].is_none() && predictions[1].is_none(),
            "config ops have no predicted return value, got {:?} / {:?}",
            predictions[0],
            predictions[1],
        );
        // Op 2 (push) composes against the staged clear+resize priors: the
        // port is resized away, so the whole-factory fold predicts the full
        // stack as leftover (no silent None — composition soundness).
        assert_eq!(
            predictions[2],
            Some(OpPrediction::FactoryBufferPush(4)),
            "push to the resized-away port accepts nothing, got {:?}",
            predictions[2],
        );
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            3,
            "clear + resize (config-class) and the push are all overlay-tracked",
        );

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: server_handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }

        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);

        let mismatch_count = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        let failure_count = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingOpFailedAtApply { .. }))
            .count();
        assert_eq!(
            mismatch_count, 0,
            "(Predicted, None) takes the warn+drop arm, not PendingResultMismatch",
        );
        assert_eq!(
            failure_count, 0,
            "apply silently early-returned (no failure pushed to operation_failures), \
             so no PendingOpFailedAtApply either",
        );
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            0,
            "warn+drop still tears down the entry",
        );
    }

    /// Two-client race on a near-full output buffer: client A pushes
    /// 50 items, client B pushes 60 items. Both predict `leftover = 0`
    /// against the cached empty buffer. Capacity is 100, so the
    /// loser's push has 10 items overflow — predicted vs authoritative
    /// diverge for the second-applied push, surfacing as
    /// `PendingResultMismatch` on exactly one client.
    #[test]
    fn two_clients_racing_factory_buffer_push_loser_emits_mismatch() {
        let mut h = build_harness_with_factory(2);
        observe_factory(&mut h, 0);
        observe_factory(&mut h, 1);

        let (_, p_a) = submit_one_op(
            &mut h,
            0,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 50),
            },
        );
        let (_, p_b) = submit_one_op(
            &mut h,
            1,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 60),
            },
        );
        // Both clients predict leftover = 0 against the empty cache.
        for (label, pred) in [("a", &p_a[0]), ("b", &p_b[0])] {
            match pred {
                Some(OpPrediction::FactoryBufferPush(leftover)) => {
                    assert_eq!(*leftover, 0, "client {label} predicts no overflow");
                }
                other => panic!("client {label}: expected Predicted(0), got {other:?}"),
            }
        }

        let handle_a = h.clients[0].0;
        let handle_b = h.clients[1].0;
        // min_apply_latency floor is 3: ops submitted at tick 0 apply on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs_a = outputs_for(&all, handle_a);
        let outputs_b = outputs_for(&all, handle_b);
        let mismatches_a = outputs_a
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        let mismatches_b = outputs_b
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatches_a + mismatches_b,
            1,
            "exactly one client should see PendingResultMismatch (loser of the apply-order race), got a={mismatches_a} b={mismatches_b}",
        );
    }

    /// Determinism: a mixed workload of factory-buffer + storage ops
    /// across 2 clients leaves server + both clients with byte-
    /// identical `state_hash`. `overlay_storage_ops`' mixed-write test
    /// extended to the factory-buffer ops. Specifically guards against the wake state from a
    /// successful push leaking into overlay state and desyncing
    /// participants.
    #[test]
    fn mixed_factory_and_storage_workload_state_hash_matches_across_participants() {
        let mut h = build_harness_with_factory(2);
        observe_factory(&mut h, 0);
        observe_factory(&mut h, 1);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        // Client 0: push to factory + storage write.
        submit_one_op(
            &mut h,
            0,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 8),
            },
        );
        submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSetSlot {
                storage: chest_ref(),
                index: 1,
                stack: Stack::new(ITEM_X, 12),
            },
        );
        // Client 1: pull from factory + storage write.
        submit_one_op(
            &mut h,
            1,
            SegmentOp::FactoryBufferPull {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                count: 3,
            },
        );
        submit_one_op(
            &mut h,
            1,
            SegmentOp::StoragePushStacks {
                storage: chest_ref(),
                stacks: vec![Stack::new(ITEM_X, 6)],
            },
        );

        for _ in 0..4 {
            let server_outputs = h.server.force_tick();
            let client_outputs = h.dispatch_server_outputs(&server_outputs);
            h.forward_client_acks(&client_outputs);
        }

        let server_hash = h.server.spatial().state_hash(h.server.universe());
        let a_hash = h.clients[0]
            .1
            .spatial()
            .state_hash(h.clients[0].1.universe());
        let b_hash = h.clients[1]
            .1
            .spatial()
            .state_hash(h.clients[1].1.universe());
        assert_eq!(
            a_hash, server_hash,
            "client A must hash identically to server (overlay must be sim-invisible)"
        );
        assert_eq!(
            b_hash, server_hash,
            "client B must hash identically to server"
        );
    }
}

mod overlay_abort {
    use super::*;
    use factory_client::FactoryBufferPort;
    use factory_client::overlay::OpPrediction;
    use factory_core::logistics::Stack;
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_core::world::{FactoryIdRef, SlotBankIdRef, StorageIdRef};
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{DroneNetworkId, FactoryId, ItemType, SlotBankId, SlotId, WorldId};

    const ITEM_X: ItemType = 7;
    const WORLD: WorldId = WorldId(0);
    const SLOT_CAP: u16 = 100;

    /// Build a harness with a single supplier drone station + chest +
    /// factory. Both sides (server + each client) must build identical
    /// segments — the lockstep contract requires byte-equal world state
    /// across participants. The station is added via `commit_segment_batch`
    /// after segment insertion (SegmentBuilder doesn't support stations).
    fn build_harness_with_station(num_clients: usize) -> TestHarness {
        build_harness_with_station_floor(num_clients, factory_server::DEFAULT_MIN_APPLY_LATENCY)
    }

    fn build_harness_with_station_floor(
        num_clients: usize,
        min_apply_latency: factory_types::Ticks,
    ) -> TestHarness {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let power_node = factory_types::PowerNodeRef::new(
            world,
            universe.world_mut(world).unwrap().add_power_node(),
        );
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        // Drone networks live on
        // the server's paired `SpatialSim`, not `Universe`. `add_station`
        // below only *stores* `network_id` (a deferred u32 ref; the
        // `DroneNetwork` object need not exist yet), so the station
        // embeds the deterministic first-network id `DroneNetworkId(0)`;
        // the actual network is added to the server's ticking
        // `SpatialSim` right after construction (same id, same default
        // config, scheduler resolves it by id at tick time).
        let drone_net = DroneNetworkId(0);
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));

        // Build the segment
        // station-empty and install it AFTER the server is
        // constructed, through the server's owned `SpatialSim` — both
        // so the bare-commit station guard is satisfied and so the
        // spatial-side `station_index` is seeded on the *same*
        // `SpatialSim` the scheduler ticks.
        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::processor(vec![(ITEM_X, 1)], vec![(ITEM_X, 1)], 5)
                    .with_slot_limit_config(cfg),
            )
            .storage(SLOT_CAP as u32, cfg)
            .build_for_world(&universe, world);

        let mut server = DedicatedServer::with_min_apply_latency(universe, min_apply_latency);
        // Add the drone network to the server's owned (fresh) SpatialSim
        // — the scheduler ticks THIS sim. First allocate on an empty
        // SpatialSim is deterministically `DroneNetworkId(0)`, matching
        // the id the station below embeds.
        let _net = server.spatial_mut().add_drone_network();
        debug_assert_eq!(_net, drone_net, "deterministic first DroneNetworkId");

        // Install the segment + station through the server's owned
        // `SpatialSim` (`add_segment` seeds the `SegmentSpatialState`;
        // `add_station` paired-commits so the station is mirrored into
        // the spatial `station_index`). Lockstep: clients install the
        // identical segment + station below.
        let segment_id = {
            let (u, s) = server.universe_and_spatial_both_mut();
            let segment_id = s.add_segment(u, world, segment).unwrap();
            add_station(u, s, segment_id, drone_net, cfg);
            segment_id
        };

        let mut clients = Vec::new();
        for i in 0..num_clients {
            let handle = ClientHandle(i as u64 + 1);
            register_client(&mut server, handle, &[WorldId(0)]);

            let mut client = NetworkedClient::new_standalone();
            client.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));
            client.set_client_id(factory_protocol::ClientId(handle.0));
            let client_drone_net = {
                let universe = client.host_mut().universe_mut();
                // `new_standalone()` already pre-allocated WORLD.
                let pn = factory_types::PowerNodeRef::new(
                    WORLD,
                    universe.world_mut(WORLD).unwrap().add_power_node(),
                );
                let pg = universe
                    .world_mut(WORLD)
                    .unwrap()
                    .add_passive_generator(10000);
                universe
                    .world_mut(WORLD)
                    .unwrap()
                    .attach_passive_generator(pg, pn)
                    .unwrap();
                // Deterministic
                // first-network id; the network is added to the
                // client's owned `SpatialSim` below (same id/config,
                // scheduler resolves by id — and the client mirror's
                // scheduler never runs anyway).
                DroneNetworkId(0)
            };
            // Add the drone network to the client's owned (mirror)
            // `SpatialSim` first — frees the `host_mut()` borrow.
            let _net = client.spatial_mut().add_drone_network();
            debug_assert_eq!(_net, client_drone_net, "deterministic first DroneNetworkId");
            let client_seg = SegmentBuilder::new()
                .factory(
                    FactoryBuilder::processor(vec![(ITEM_X, 1)], vec![(ITEM_X, 1)], 5)
                        .with_slot_limit_config(cfg),
                )
                .storage(SLOT_CAP as u32, cfg)
                .build_for_world(client.universe(), WORLD);
            // The client's
            // `ClientWorldMut::insert_segment` installs into core only;
            // seed the paired `SegmentSpatialState` with the registered
            // id so the client's `commit_segment_batch` —
            // which routes through `SpatialSim::commit_segment_batch_paired`
            // — mirrors the station into the client's spatial
            // `station_index`, keeping it lockstep-equal to the server.
            client
                .world_mut(WORLD)
                .unwrap()
                .insert_segment(segment_id, client_seg)
                .unwrap();
            client.spatial_mut().seed_segment_spatial(segment_id);
            let mut station_batch = SegmentMutationBatch::new();
            station_batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_X, SLOT_CAP, false)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: client_drone_net,
                    local_drones: DroneModeConfig::new(2),
                    global_drones: DroneModeConfig::default(),
                },
            });
            client
                .world_mut(WORLD)
                .unwrap()
                .commit_segment_batch(segment_id, station_batch)
                .unwrap()
                .unwrap();
            clients.push((handle, client));
        }

        TestHarness {
            server,
            clients,
            segment_id,
            cfg,
            power_node: factory_types::PowerNodeRef::new(WORLD, factory_types::PowerNodeId::new(0)),
            next_request_id: 0,
        }
    }

    /// A station-bearing batch must
    /// be committed through `SpatialSim::commit_segment_batch_paired`
    /// so the spatial-side `station_index` mirrors `coordinates` /
    /// `network_id` — a bare `Universe::commit_segment_batch` panics
    /// under `sanity-check`. `segment` must already carry a
    /// `SegmentSpatialState` entry in `spatial` (installed via
    /// `SpatialSim::add_segment` / `insert_segment`).
    fn add_station(
        universe: &mut Universe,
        spatial: &mut factory_drone::SpatialSim,
        segment: SegmentId,
        drone_net: DroneNetworkId,
        cfg: SlotLimitConfigId,
    ) {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_X, SLOT_CAP, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        spatial
            .commit_segment_batch_paired(universe, segment, batch)
            .unwrap()
            .unwrap();
    }

    fn station_ref_external() -> SlotBankIdRef {
        SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO)
    }

    fn chest_ref() -> StorageIdRef {
        StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO)
    }

    fn factory_ref_external() -> FactoryIdRef {
        FactoryIdRef::existing(FactoryId::new(0), FactoryGeneration::ZERO)
    }

    fn observe_station(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_station(segment, SlotBankId::new(0));
    }

    fn observe_chest(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_storage(segment, StorageId::new(0));
    }

    fn observe_factory(h: &mut TestHarness, client_index: usize) {
        let segment = h.segment_id;
        let (_, client) = &mut h.clients[client_index];
        client
            .observation_mut(WORLD)
            .unwrap()
            .observe_factory(segment, FactoryId::new(0));
    }

    fn submit_one_op(
        h: &mut TestHarness,
        client_index: usize,
        op: SegmentOp,
    ) -> (u64, Vec<Option<OpPrediction>>) {
        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[client_index];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(segment, vec![op])
            .unwrap();
        let request_id = ack.request_id;
        let predictions = ack.predictions;
        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        (request_id, predictions)
    }

    fn tick_and_collect_all(h: &mut TestHarness) -> Vec<(ClientHandle, Vec<ClientOutput>)> {
        let server_outputs = h.server.force_tick();
        let client_outputs = h.dispatch_server_outputs(&server_outputs);
        h.forward_client_acks(&client_outputs);
        client_outputs
    }

    fn outputs_for(
        all: &[(ClientHandle, Vec<ClientOutput>)],
        target: ClientHandle,
    ) -> Vec<ClientOutput> {
        all.iter()
            .filter(|(h, _)| *h == target)
            .flat_map(|(_, outs)| outs.iter().cloned())
            .collect()
    }

    /// `slot_add_items` round-trip: predicted new count matches
    /// authoritative; overlay drops; no mismatch.
    #[test]
    fn slot_add_items_round_trip() {
        let mut h = build_harness_with_station(1);
        observe_station(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotAddItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 25,
            },
        );
        match &predictions[0] {
            Some(OpPrediction::SlotAddItems(new_count)) => assert_eq!(*new_count, 25),
            other => panic!("expected Predicted(25), got {other:?}"),
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "predicted match should not emit mismatch"
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// `slot_remove_items` round-trip on an empty slot:
    /// predicted 0 (clamped), authoritative 0, no mismatch.
    #[test]
    fn slot_remove_items_empty_round_trip() {
        let mut h = build_harness_with_station(1);
        observe_station(&mut h, 0);

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotRemoveItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 5,
            },
        );
        match &predictions[0] {
            Some(OpPrediction::SlotRemoveItems(removed)) => assert_eq!(*removed, 0),
            other => panic!("expected Predicted(0), got {other:?}"),
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
        );
    }

    /// In-batch composition: a single `request_segment` with `[add,
    /// remove]` against the same `(station, slot)` domain. The remove's
    /// prediction must see the post-add state.
    #[test]
    fn in_batch_add_then_remove_chains_correctly() {
        let mut h = build_harness_with_station(1);
        observe_station(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    SegmentOp::SlotAddItems {
                        bank: station_ref_external(),
                        slot: SlotId(0),
                        quantity: 30,
                    },
                    SegmentOp::SlotRemoveItems {
                        bank: station_ref_external(),
                        slot: SlotId(0),
                        quantity: 12,
                    },
                ],
            )
            .unwrap();

        match &ack.predictions[0] {
            Some(OpPrediction::SlotAddItems(c)) => {
                assert_eq!(*c, 30);
            }
            other => panic!("expected Predicted(30), got {other:?}"),
        }
        match &ack.predictions[1] {
            Some(OpPrediction::SlotRemoveItems(removed)) => assert_eq!(*removed, 12),
            other => panic!("expected Predicted(12), got {other:?}"),
        }

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        // min_apply_latency floor is 3: op submitted at tick 0 applies on the
        // 3rd tick. Advance the two lead-in ticks (no apply yet), then capture
        // the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "in-batch add-then-remove predictions must match authoritative"
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// In-batch mixed-kind across all three bins: storage_item_ops
    /// (kind=0), factory_buffer_item_ops (kind=1), slot_item_ops
    /// (kind=2). Disjoint domains; each prediction must independently
    /// match its bin's apply.
    #[test]
    fn in_batch_mixed_three_kinds_match_authoritative() {
        let mut h = build_harness_with_station(1);
        observe_station(&mut h, 0);
        observe_factory(&mut h, 0);
        observe_chest(&mut h, 0);

        let segment = h.segment_id;
        let (handle, client) = &mut h.clients[0];
        let handle = *handle;
        let ack = client
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .request_segment(
                segment,
                vec![
                    // Bin 0: storage_item_ops.
                    SegmentOp::StorageSetSlot {
                        storage: chest_ref(),
                        index: 0,
                        stack: Stack::new(ITEM_X, 20),
                    },
                    // Bin 1: factory_buffer_item_ops.
                    SegmentOp::FactoryBufferPush {
                        factory: factory_ref_external(),
                        port: FactoryBufferPort::Input(0),
                        stack: Stack::new(ITEM_X, 4),
                    },
                    // Bin 2: slot_item_ops.
                    SegmentOp::SlotAddItems {
                        bank: station_ref_external(),
                        slot: SlotId(0),
                        quantity: 7,
                    },
                ],
            )
            .unwrap();

        assert!(matches!(
            &ack.predictions[0],
            Some(OpPrediction::StorageSetSlot(None)),
        ));
        assert!(matches!(
            &ack.predictions[1],
            Some(OpPrediction::FactoryBufferPush(0)),
        ));
        assert!(matches!(
            &ack.predictions[2],
            Some(OpPrediction::SlotAddItems(7)),
        ));

        for output in ack.outputs {
            if let ClientOutput::SendSegmentMutationRequest(request) = output {
                let server_outputs = h.server.process(ServerInput::ClientMutation {
                    client: handle,
                    request,
                });
                h.dispatch_server_outputs(&server_outputs);
            }
        }
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
                .count(),
            0,
            "mixed-bin predictions must each match their bin's apply",
        );
    }

    /// Unobserved station — cache miss → no overlay entry, no per-op
    /// event. Request still ships; mirrors the storage / factory
    /// versions.
    #[test]
    fn unobserved_station_skips_overlay_request_still_ships() {
        let mut h = build_harness_with_station(1);
        // No observe_station call.

        let (_, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotAddItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 7,
            },
        );
        assert!(
            predictions[0].is_none(),
            "unobserved station should skip overlay, got {:?}",
            predictions[0],
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
        let all = tick_and_collect_all(&mut h);
        let outputs = outputs_for(&all, h.clients[0].0);
        let mismatch_count = outputs
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatch_count, 0,
            "unobserved → no overlay entry → no per-op mismatch event",
        );
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Cancel-by-`request_id` on a batch that's overlay-tracked op kinds
    /// only but targets an unobserved entity: with the overlay's full-abort,
    /// the batch produces zero overlay entries (`predictions[0]` is
    /// `None`), so `OverlayService::rebind_to_handle` no-ops on the
    /// `SegmentMutationAccepted` broadcast. Cancel still works because
    /// `sim_state.requests.request_to_handle` is populated
    /// independently — `mutations().cancel(request_id)` returns Ok
    /// with the `SendCancelScheduledMutation` envelope. Verifies the
    /// cancel pipeline doesn't panic on an empty overlay state.
    #[test]
    fn cancel_unpredictable_only_batch_succeeds_with_empty_overlay() {
        // Cancel requires `cancel_at_tick < apply_at_tick`.
        // Floor of 3 schedules at apply_at_tick = current+3, leaving
        // a 2-tick window for the cancel broadcast (cancel_at_tick =
        // min(0+3, 3-1) = 2 < 3). Floor is construction-only.
        let mut h = build_harness_with_station_floor(1, 3);
        // No observe_station call — predict_one returns None for
        // every op; no overlay entries staged.

        let (request_id, predictions) = submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotAddItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 7,
            },
        );
        assert!(predictions[0].is_none());
        assert_eq!(
            h.clients[0].1.services().overlay().pending_count(),
            0,
            "unpredictable op produces no overlay entry",
        );

        // The SegmentMutationAccepted broadcast lands as part of the prior
        // dispatch. The client's request_to_handle map is now
        // populated; overlay's request_to_handle stays empty (no
        // entries to bind). Both invariants matter for cancel.

        let cancel_outputs = h.clients[0]
            .1
            .world_mut(WORLD)
            .unwrap()
            .mutations()
            .cancel(request_id)
            .expect(
                "cancel must succeed on an unpredictable-only batch — \
                 the request_to_handle binding is independent of overlay tracking",
            );
        assert_eq!(cancel_outputs.len(), 1);
        assert!(
            matches!(
                &cancel_outputs[0],
                ClientOutput::SendCancelScheduledMutation(_)
            ),
            "expected SendCancelScheduledMutation, got {:?}",
            cancel_outputs[0],
        );

        // Overlay queue stays empty across cancel.
        assert_eq!(h.clients[0].1.services().overlay().pending_count(), 0);
    }

    /// Two-client race on a slot with 1 item: both predict
    /// `removed = 1` against the cached count of 1. Only the first
    /// applied wins; the loser's prediction (1) diverges from
    /// authoritative (0).
    #[test]
    fn two_clients_racing_remove_loser_emits_mismatch() {
        let mut h = build_harness_with_station(2);
        observe_station(&mut h, 0);
        observe_station(&mut h, 1);

        // Seed the slot with 1 item via a prior request from client 0,
        // run a few ticks to land the change and propagate to caches.
        submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotAddItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 1,
            },
        );
        for _ in 0..3 {
            let server_outputs = h.server.force_tick();
            let client_outputs = h.dispatch_server_outputs(&server_outputs);
            h.forward_client_acks(&client_outputs);
        }

        let (_, p_a) = submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotRemoveItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 1,
            },
        );
        let (_, p_b) = submit_one_op(
            &mut h,
            1,
            SegmentOp::SlotRemoveItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 1,
            },
        );
        for (label, pred) in [("a", &p_a[0]), ("b", &p_b[0])] {
            match pred {
                Some(OpPrediction::SlotRemoveItems(removed)) => {
                    assert_eq!(*removed, 1, "client {label} predicts removing 1");
                }
                other => panic!("client {label}: expected Predicted(1), got {other:?}"),
            }
        }

        let handle_a = h.clients[0].0;
        let handle_b = h.clients[1].0;
        // min_apply_latency floor is 3: the racing ops submitted at tick 0
        // apply on the 3rd tick. Advance the two lead-in ticks (no apply yet),
        // then capture the apply tick's outputs.
        tick_and_collect_all(&mut h);
        tick_and_collect_all(&mut h);
        let all = tick_and_collect_all(&mut h);
        let outputs_a = outputs_for(&all, handle_a);
        let outputs_b = outputs_for(&all, handle_b);
        let mismatches_a = outputs_a
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        let mismatches_b = outputs_b
            .iter()
            .filter(|o| matches!(o, ClientOutput::PendingResultMismatch { .. }))
            .count();
        assert_eq!(
            mismatches_a + mismatches_b,
            1,
            "exactly one client should see PendingResultMismatch (loser of the apply-order race), got a={mismatches_a} b={mismatches_b}",
        );
    }

    /// Determinism: a mixed workload across all three op families
    /// (storage / factory-buffer / station-slot) leaves server +
    /// both clients with byte-identical `state_hash`. Guards against
    /// wake/dirty state from station-slot apply leaking into overlay
    /// state.
    #[test]
    fn mixed_three_kind_workload_state_hash_matches_across_participants() {
        let mut h = build_harness_with_station(2);
        observe_station(&mut h, 0);
        observe_station(&mut h, 1);
        observe_factory(&mut h, 0);
        observe_factory(&mut h, 1);
        observe_chest(&mut h, 0);
        observe_chest(&mut h, 1);

        // Client 0: add station + storage write.
        submit_one_op(
            &mut h,
            0,
            SegmentOp::SlotAddItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 8,
            },
        );
        submit_one_op(
            &mut h,
            0,
            SegmentOp::StorageSetSlot {
                storage: chest_ref(),
                index: 1,
                stack: Stack::new(ITEM_X, 12),
            },
        );
        // Client 1: factory push + station remove.
        submit_one_op(
            &mut h,
            1,
            SegmentOp::FactoryBufferPush {
                factory: factory_ref_external(),
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 5),
            },
        );
        submit_one_op(
            &mut h,
            1,
            SegmentOp::SlotRemoveItems {
                bank: station_ref_external(),
                slot: SlotId(0),
                quantity: 2,
            },
        );

        for _ in 0..4 {
            let server_outputs = h.server.force_tick();
            let client_outputs = h.dispatch_server_outputs(&server_outputs);
            h.forward_client_acks(&client_outputs);
        }

        let server_hash = h.server.spatial().state_hash(h.server.universe());
        let a_hash = h.clients[0]
            .1
            .spatial()
            .state_hash(h.clients[0].1.universe());
        let b_hash = h.clients[1]
            .1
            .spatial()
            .state_hash(h.clients[1].1.universe());
        assert_eq!(
            a_hash, server_hash,
            "client A must hash identically to server (overlay must be sim-invisible)"
        );
        assert_eq!(
            b_hash, server_hash,
            "client B must hash identically to server"
        );
    }
}

// =============================================================================
// Subscribe protocol + broadcast filtering tests
// =============================================================================
//
// These tests exercise the wire surface directly via
// `DedicatedServer::process` / `force_tick` rather than going through the
// `TestHarness` (which pre-subscribes every client to every world via
// `register_client`). The subscribe protocol path needs to start from an
// unsubscribed client to prove the messages do their job.

#[cfg(test)]
mod subscribe_protocol_tests {
    use super::*;
    use factory_protocol::{SubscribeRejectionReason, SubscribeWorld, UnsubscribeWorld};
    use factory_spatial::WorldCoords;
    use factory_types::{ClientRequestId, WorldId};

    fn build_two_world_universe() -> (Universe, WorldId, WorldId, SegmentId, SegmentId) {
        let mut universe = Universe::new();
        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
        let seg_b = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_b);
        let seg_b_id = universe.add_segment(world_b, seg_b).unwrap();
        (universe, world_a, world_b, seg_a_id, seg_b_id)
    }

    fn build_single_world_universe() -> (Universe, WorldId, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, seg).unwrap();
        (universe, world, seg_id)
    }

    #[test]
    fn subscribe_world_round_trip_acks() {
        let (universe, world, _seg_id) = build_single_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client = ClientHandle(1);
        // Bare connect (no worlds) so the client exists but observes nothing.
        let _ = server.process(ServerInput::ClientConnected { client });

        let outputs = server.process(ServerInput::ClientSubscribeWorld {
            client,
            request: SubscribeWorld {
                request_id: ClientRequestId(7),
                world_id: world,
            },
        });
        let acked = outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::SendWorldSubscribed { client: c, ack }
                    if *c == client && ack.world_id == world && ack.request_id == ClientRequestId(7)
            )
        });
        assert!(
            acked,
            "expected SendWorldSubscribed for the single world, got {:?}",
            outputs
        );
    }

    #[test]
    fn subscribe_unknown_world_rejects() {
        let (universe, _world_a, _world_b, _seg_a_id, _seg_b_id) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client = ClientHandle(1);
        let _ = server.process(ServerInput::ClientConnected { client });

        let bogus = WorldId(999);
        let outputs = server.process(ServerInput::ClientSubscribeWorld {
            client,
            request: SubscribeWorld {
                request_id: ClientRequestId(11),
                world_id: bogus,
            },
        });
        let rejected = outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::SendSubscribeRejected { client: c, rejection }
                    if *c == client
                        && rejection.world_id == bogus
                        && rejection.reason == SubscribeRejectionReason::WorldNotFound
            )
        });
        assert!(
            rejected,
            "expected SendSubscribeRejected, got {:?}",
            outputs
        );
    }

    #[test]
    fn unsubscribe_world_acks_and_drops_subscription() {
        // Single-world universe: registering with `&[world]` puts the
        // client at full coverage.
        let (universe, world, _seg_id) = build_single_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client = ClientHandle(1);
        let _ = register_client(&mut server, client, &[world]);

        let outputs = server.process(ServerInput::ClientUnsubscribeWorld {
            client,
            request: UnsubscribeWorld {
                request_id: ClientRequestId(42),
                world_id: world,
            },
        });
        let acked = outputs.iter().any(|o| matches!(
            o,
            ServerOutput::SendWorldUnsubscribed { client: c, ack }
                if *c == client && ack.world_id == world && ack.request_id == ClientRequestId(42)
        ));
        assert!(acked, "expected SendWorldUnsubscribed, got {:?}", outputs);
    }

    /// On unsubscribe the originator's
    /// still-pending mutations targeting the unsubscribed world are
    /// auto-cancelled, so the originator-success / originator-failure
    /// observability contract stays symmetric.
    #[test]
    fn unsubscribe_cancels_originators_pending_mutations() {
        use factory_protocol::mutation::{SegmentMutationRequest, SegmentOp};

        let (universe, world, seg_id) = build_single_world_universe();
        let cfg = SlotLimitConfigId(0);
        // 5-tick apply latency so the submitted mutation stays pending
        // long enough for the unsubscribe to find it. Floor is
        // construction-only.
        let mut server = DedicatedServer::with_min_apply_latency(universe, 5);
        let client = ClientHandle(1);
        let _ = register_client(&mut server, client, &[world]);

        let outputs = server.process(ServerInput::ClientMutation {
            client,
            request: SegmentMutationRequest {
                request_id: 99,
                segment_id: seg_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(50, cfg),
                }],
            },
        });
        let scheduled_handle = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. }
                    if scheduled.request_id == 99 =>
                {
                    Some(scheduled.handle)
                }
                _ => None,
            })
            .expect("submitted mutation must be scheduled");

        let unsub_outputs = server.process(ServerInput::ClientUnsubscribeWorld {
            client,
            request: UnsubscribeWorld {
                request_id: ClientRequestId(7),
                world_id: world,
            },
        });

        let cancelled = unsub_outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::BroadcastCancelled { cancelled, .. }
                    if cancelled.handle == scheduled_handle
            )
        });
        assert!(
            cancelled,
            "unsubscribe must auto-cancel originator's pending mutation, got {:?}",
            unsub_outputs
        );
        let acked = unsub_outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::SendWorldUnsubscribed { client: c, ack }
                    if *c == client
                        && ack.world_id == world
                        && ack.request_id == ClientRequestId(7)
            )
        });
        assert!(
            acked,
            "unsubscribe ack must still ship after auto-cancel, got {:?}",
            unsub_outputs
        );
    }

    #[test]
    fn subscribe_is_idempotent() {
        let (universe, world, _seg_id) = build_single_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client = ClientHandle(1);
        let _ = register_client(&mut server, client, &[world]);

        // Subscribing again to the same world acks again — no error surface
        // for already-subscribed (the client may have lost track of its
        // subscription state across reconnects).
        let outputs = server.process(ServerInput::ClientSubscribeWorld {
            client,
            request: SubscribeWorld {
                request_id: ClientRequestId(2),
                world_id: world,
            },
        });
        let acked = outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::SendWorldSubscribed { client: c, ack }
                    if *c == client && ack.world_id == world
            )
        });
        assert!(acked, "subscribing again must ack, not error");
    }

    // -----------------------------------------------------------------------------
    // `UniverseOp::RemoveWorld` end-to-end with a real client
    // -----------------------------------------------------------------------------

    /// A server-driven
    /// `UniverseOp::RemoveWorld` reaches the client through the
    /// universe-mutation lifecycle. The client receives the schedule
    /// broadcast first (queueing the op), then on `ReceiveTick` the
    /// queued op applies via
    /// `apply_scheduled_universe_mutations_impl`. The apply path
    /// consumes `UniverseOpOutcome::world_removed` and runs
    /// `on_world_removed_inner` in lockstep — scrubbing scheduled
    /// queues, handle mappings, overlay, pending constructions, and
    /// per-segment service caches. The subsequent
    /// `SendWorldUnsubscribed { reason: WorldRemoved }` arrives
    /// after the apply has already removed the world; its handler
    /// hits the idempotent `None` branch (true no-op now).
    ///
    /// This test exercises the **apply path** (the regression-prone
    /// case). It captures the
    /// `BroadcastUniverseMutationScheduled` outputs returned from
    /// `schedule_server_universe_mutation` and dispatches them — a
    /// version that discards them never queues the op, and the test
    /// "passes" vacuously via the
    /// `WorldUnsubscribed`-driven Some-branch fallback (which doesn't
    /// fire in the real flow).
    #[test]
    fn remove_world_op_destroys_world_end_to_end_on_client() {
        use factory_protocol::UnsubscribeReason;
        use factory_protocol::mutation::UniverseOp;

        let (universe, world_a, world_b, _seg_a_id, _seg_b_id) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let _ = register_client(&mut server, client_handle, &[world_a, world_b]);

        // Build a real client; ship the welcome handshake so it can
        // process subsequent broadcasts. Welcome carries no worlds —
        // sim_state.assigned_worlds is populated by the SendUniverseContext
        // that follows in the initial setup.
        let mut client = factory_client::NetworkedClient::new();
        let _ = client.process(factory_client::ClientInput::ReceiveWelcome {
            assigned_worlds: vec![],
            initial_tick: 0,
        });
        // Ship a UniverseContext snapshot from the server so the client
        // mirrors the universe + assigned_worlds. `assigned_worlds`
        // lives on the sibling
        // `SpatialUniverseContext`; feed both halves (spatial paired
        // with the core context — disjoint appliers).
        let ctx = server.universe().universe_context_snapshot();
        let mut spatial = server.spatial().spatial_universe_context(server.universe());
        spatial.assigned_worlds = vec![world_a, world_b];
        let _ = client.process(factory_client::ClientInput::ReceiveAddonUniverseContext {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&spatial),
        });
        let _ = client.process(factory_client::ClientInput::ReceiveUniverseContext {
            context: Box::new(ctx),
        });
        assert!(client.universe().world(world_b).is_some());

        // Server schedules RemoveWorld(B). Capture the schedule outputs
        // and dispatch them so the client's
        // `scheduled_universe_mutations` queue gets the op for its own
        // `apply_at_tick` drain (delay 1 clamps up to the floor of 3).
        // Discarding these skips the apply path entirely.
        let (_handle, sched_outs) = server
            .schedule_server_universe_mutation(UniverseOp::RemoveWorld { world_id: world_b }, 1)
            .expect("schedule");
        for out in &sched_outs {
            if let ServerOutput::BroadcastUniverseMutationScheduled {
                recipients,
                scheduled,
            } = out
                && recipients.contains(&client_handle)
            {
                let _ = client.process(
                    factory_client::ClientInput::ReceiveUniverseMutationScheduled(
                        scheduled.clone(),
                    ),
                );
            }
        }

        // Ack so try_tick can advance.
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });

        // min_apply_latency floor is 3: scheduled at tick 0 (delay clamps up
        // to 3), the RemoveWorld op applies on the 3rd tick — on BOTH the
        // server and (via the client's own queued drain in ReceiveTick) the
        // client. Advance the two lead-in ticks, dispatching each to the
        // client so its current_tick tracks the server; world_b survives on
        // both sides until the apply tick. Re-ack each tick.
        for _ in 0..2 {
            let lead_in = server.try_tick();
            for out in &lead_in {
                match out {
                    ServerOutput::SendAddonTick {
                        client: c,
                        tag,
                        payload,
                    } if *c == client_handle => {
                        let _ = client.process(factory_client::ClientInput::ReceiveAddonTick {
                            tag: *tag,
                            payload: payload.clone(),
                        });
                    }
                    ServerOutput::SendTick {
                        client: c,
                        tick,
                        segment_mutations_applied,
                        world_mutations_applied,
                        world_checksums,
                        ..
                    } if *c == client_handle => {
                        let _ = client.process(factory_client::ClientInput::ReceiveTick {
                            tick: *tick,
                            segment_mutations_applied: segment_mutations_applied.clone(),
                            world_mutations_applied: world_mutations_applied.clone(),
                            world_checksums: world_checksums.clone(),
                        });
                        // Lead-in: the op has not reached its apply tick, so
                        // world_b is still present on the client.
                        assert!(
                            client.universe().world(world_b).is_some(),
                            "lead-in tick: world_b not removed yet",
                        );
                    }
                    _ => {}
                }
            }
            // The RemoveWorld must not have applied on the server yet either.
            assert!(
                !lead_in
                    .iter()
                    .any(|o| matches!(o, ServerOutput::SendWorldUnsubscribed { .. })),
                "lead-in tick: RemoveWorld not applied on server yet",
            );
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
        }

        // Tick 3 (apply_at_tick): the RemoveWorld applies.
        let server_outs = server.try_tick();

        // Dispatch the server's tick outputs to the client. The
        // wire-order is `SendTick` → `BroadcastAppliedUniverseMutation`
        // → `SendWorldUnsubscribed`. `ReceiveTick`'s handler runs the
        // sim phase, which drains the queued `RemoveWorld` op and
        // invokes `on_world_removed_inner` synchronously — so by the
        // time `SendWorldUnsubscribed` arrives, the world is already
        // gone locally and the unsubscribe handler hits the None
        // branch (true no-op).
        let mut saw_world_unsubscribed_remove = false;
        for out in &server_outs {
            match out {
                // Paired drone/spatial
                // sibling (no drone payload in this test; deliver for
                // wire-shape fidelity — emitted before `SendTick`).
                ServerOutput::SendAddonTick {
                    client: c,
                    tag,
                    payload,
                } if *c == client_handle => {
                    let _ = client.process(factory_client::ClientInput::ReceiveAddonTick {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::SendTick {
                    client: c,
                    tick,
                    segment_mutations_applied,
                    world_mutations_applied,
                    world_checksums,
                    ..
                } if *c == client_handle => {
                    let _ = client.process(factory_client::ClientInput::ReceiveTick {
                        tick: *tick,
                        segment_mutations_applied: segment_mutations_applied.clone(),
                        world_mutations_applied: world_mutations_applied.clone(),
                        world_checksums: world_checksums.clone(),
                    });
                    // After `ReceiveTick`, the apply path must have
                    // removed world_b locally — before any subsequent
                    // `SendWorldUnsubscribed` arrives. This is the
                    // load-bearing assertion: it proves the apply
                    // path (not the fallback unsubscribe path) ran.
                    assert!(
                        client.universe().world(world_b).is_none(),
                        "apply path must remove world_b during ReceiveTick — \
                         before SendWorldUnsubscribed arrives",
                    );
                    // assigned_worlds also scrubbed by the apply
                    // path's `on_world_removed_inner` call.
                    assert!(
                        !client.assigned_worlds().contains(&world_b),
                        "apply path must scrub assigned_worlds during ReceiveTick",
                    );
                }
                ServerOutput::BroadcastAppliedUniverseMutation {
                    recipients,
                    applied,
                } if recipients.contains(&client_handle) => {
                    let _ = client.process(
                        factory_client::ClientInput::ReceiveUniverseMutationApplied(
                            applied.clone(),
                        ),
                    );
                }
                ServerOutput::SendWorldUnsubscribed { client: c, ack }
                    if *c == client_handle && ack.reason == UnsubscribeReason::WorldRemoved =>
                {
                    saw_world_unsubscribed_remove = true;
                    let _ = client.process(factory_client::ClientInput::ReceiveWorldUnsubscribed(
                        ack.clone(),
                    ));
                }
                _ => {}
            }
        }
        assert!(
            saw_world_unsubscribed_remove,
            "server must emit SendWorldUnsubscribed(WorldRemoved) for the subscribed client",
        );

        // World B is gone from the client's local universe; A intact.
        assert!(
            client.universe().world(world_b).is_none(),
            "client must drop world_b from its local universe after RemoveWorld",
        );
        assert!(client.universe().world(world_a).is_some());
        assert_eq!(client.assigned_worlds(), &[world_a]);

        // Drive a second tick_sim on the client to confirm the apply
        // path is idempotent — the queued RemoveWorld op already
        // applied, so this is a no-op. Must not panic; world A
        // intact, world B gone.
        let _ = client.tick_sim();
        assert!(client.universe().world(world_a).is_some());
        assert!(client.universe().world(world_b).is_none());
    }

    /// User-initiated unsubscribe (`reason:
    /// UserRequested`) still routes through
    /// `handle_world_unsubscribed_inner`'s Some-branch (the world is
    /// locally present at handler time because no preceding apply
    /// has removed it). Confirms the unsubscribe-handler idempotency
    /// doesn't break the user-initiated path.
    #[test]
    fn user_initiated_unsubscribe_still_scrubs_via_some_branch() {
        let (universe, world_a, world_b, _seg_a_id, _seg_b_id) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let _ = register_client(&mut server, client_handle, &[world_a, world_b]);

        let mut client = factory_client::NetworkedClient::new();
        let _ = client.process(factory_client::ClientInput::ReceiveWelcome {
            assigned_worlds: vec![],
            initial_tick: 0,
        });
        // `assigned_worlds` lives on the
        // sibling `SpatialUniverseContext`; feed both halves.
        let ctx = server.universe().universe_context_snapshot();
        let mut spatial = server.spatial().spatial_universe_context(server.universe());
        spatial.assigned_worlds = vec![world_a, world_b];
        let _ = client.process(factory_client::ClientInput::ReceiveAddonUniverseContext {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&spatial),
        });
        let _ = client.process(factory_client::ClientInput::ReceiveUniverseContext {
            context: Box::new(ctx),
        });
        assert!(client.universe().world(world_b).is_some());

        // User-initiated `WorldUnsubscribed` — no preceding apply,
        // so the world is still locally present when the handler
        // runs. Hits the Some-branch → full `on_world_removed_inner`
        // scrub.
        let _ = client.process(factory_client::ClientInput::ReceiveWorldUnsubscribed(
            factory_protocol::WorldUnsubscribed {
                request_id: factory_types::ClientRequestId(42),
                world_id: world_b,
                reason: factory_protocol::UnsubscribeReason::UserRequested,
            },
        ));

        // World B gone from local universe; A intact; assigned_worlds scrubbed.
        assert!(client.universe().world(world_b).is_none());
        assert!(client.universe().world(world_a).is_some());
        assert_eq!(client.assigned_worlds(), &[world_a]);
    }
}

// =============================================================================
// World-removal cascade — cross-world drone cleanup wire routing
// =============================================================================
//
// Regression for the post-2026-05-15 fix that deleted the buggy intra-W
// `DemandExpired` filter from
// `Universe::cascade_drone_state_for_removed_world`. The deleted filter
// dropped cleanup entries whose `demander_segment` was in the removed
// world, which broke cross-world PUSH cleanup: a client subscribed only
// to the supplier-side world would never receive the `Converted` signal
// it needs to re-queue the drone's `Return` event.
//
// The companion server-side state test lives in
// `factory-core/tests/drone/world_removal_cascade.rs` and verifies the
// cascade emits the right entries. This module's tests verify the wire
// routing layer: that the emitted entry actually reaches a client
// subscribed only to the surviving (supplier) world via
// `SendTick.drone_outputs.demand_expirations`.

#[cfg(test)]
mod world_removal_cascade_wire_routing {
    use super::*;
    use factory_core::logistics::{Belt, BufferRef, ConnectionBufferArrays, RouterArrays, Storage};
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::production::FactoryArrays;
    use factory_core::utils::builders::FactoryBuilder;
    use factory_core::world::graph::{
        GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
    };
    use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
    use factory_core::world::segment::Segment;
    use factory_drone::{FlightDirection, FlightDisposition};
    use factory_protocol::mutation::UniverseOp;
    use factory_spatial::DroneModeConfig;
    use factory_spatial::{GlobalPosition, WorldCoords};
    use factory_types::{
        BeltDistance, BeltId, BeltSpeed, CompactPower, DroneNetworkId, FactoryId, FlightId,
        ITEM_SIZE, ItemType, PowerNetworkRef, PowerNodeRef, SlotBankId, SlotId, SlotLimitConfigId,
        StorageId, Ticks, TransportMode,
    };

    pub(super) const ITEM_X: ItemType = 1;
    const CYCLE_TICKS: u16 = 5;
    const ENERGY_PER_TICK: u64 = 100;
    const SUPPLIER_DRONES: u16 = 2;
    pub(super) const SUPPLIER_INITIAL_ITEMS: u16 = 50;
    pub(super) const POWER_GEN: CompactPower = 5_000;
    /// Capacity + seeded charge of the flight owner's linked segment
    /// power buffer — covers every round trip these fixtures
    /// fly (~320 J per 80-distance Local round trip).
    pub(super) const TRIP_BUFFER_ENERGY: u32 = 10_000;

    pub(super) fn add_power_network(
        universe: &mut Universe,
        world_id: WorldId,
        power: CompactPower,
    ) -> (PowerNodeRef, PowerNetworkRef) {
        let node_ref = PowerNodeRef::new(
            world_id,
            universe.world_mut(world_id).unwrap().add_power_node(),
        );
        let net_ref = universe.network_for_node(node_ref).expect("network exists");
        let mut world = universe.world_mut(world_id).unwrap();
        let generator = world.add_passive_generator(power);
        world
            .attach_passive_generator(generator, node_ref)
            .expect("attach generator");
        (node_ref, net_ref)
    }

    /// Supplier segment shell (factory + storage + belt). The supplier
    /// station and its pre-staged items are added separately via
    /// [`add_push_supplier_station`] over the orchestrator's
    /// commit_segment_batch path.
    pub(super) fn build_push_supplier_segment(
        segment_id: SegmentId,
        power_node: PowerNodeRef,
        cfg: SlotLimitConfigId,
    ) -> Segment {
        let mut factory_arrays = FactoryArrays::new();
        let factory_0 = {
            let config = FactoryBuilder::source(ITEM_X, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK)
                .to_config();
            factory_arrays.add_from_config(config, CYCLE_TICKS, SlotLimitConfigId(0))
        };

        let belts = vec![Belt::new(
            ITEM_SIZE as BeltDistance * 4,
            ITEM_SIZE as BeltSpeed,
        )];
        let storage = Storage::new(1000, cfg);

        let mut pool = ConnectionBufferArrays::new();
        let src_out = pool.allocate_output_item(
            SlotLimitConfigId(0),
            Some(1),
            factory_core::logistics::buffer::BufferFilter::Typed(ITEM_X),
        );
        factory_arrays.set_output_buffer_ids(factory_0, &[src_out]);

        let edges = vec![GraphEdge::new(
            BeltId::new(0),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(0)),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(src_out),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Storage(StorageId::new(0)),
                    GraphConnectionKind::Input,
                    0,
                ),
                BufferRef::Storage(StorageId::new(0)),
            ),
        )];

        Segment::with_id(
            segment_id,
            belts,
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            pool,
            edges,
        )
    }

    /// Add a PUSH-enabled supplier station + pre-staged items via the
    /// station-aware paired commit
    /// (`SpatialSim::commit_segment_batch_paired` — a bare
    /// `Universe::commit_segment_batch` of a station-bearing batch
    /// panics under `sanity-check`; the paired path also mirrors the
    /// station's distinct `coordinates` into the spatial `station_index`
    /// the drone scheduler reads). `segment_id` must already carry a
    /// `SegmentSpatialState` entry in `spatial`. Two-step because the
    /// segment-builder doesn't take SlotBankSpec.
    fn add_push_supplier_station(
        universe: &mut Universe,
        spatial: &mut factory_drone::SpatialSim,
        segment_id: SegmentId,
        drone_network: DroneNetworkId,
        coords: GlobalPosition,
    ) -> SlotBankId {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM_X, 100, true)], // push_enabled=true
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: coords,
                network_id: drone_network,
                local_drones: DroneModeConfig::new(SUPPLIER_DRONES),
                global_drones: DroneModeConfig::default(),
            },
        });
        // trip energy lives on a segment-local power buffer
        // linked as the station's `power_source` (charge seeded
        // directly; charge_rate 0 — no network charging in the fixture).
        batch.add_power_buffer(TRIP_BUFFER_ENERGY, 0);
        let result = spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();
        let station_local = result.added_slot_banks[0].as_ref().unwrap().0;
        let (buffer, generation) = result.added_power_buffers[0].expect("power-buffer add");
        {
            let seg_arc = universe.segment(segment_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            seg.power_buffer_arrays_mut()
                .add_charge(buffer, TRIP_BUFFER_ENERGY);
        }
        spatial
            .apply_station_power_source_change(
                universe,
                segment_id,
                station_local,
                Some((buffer, generation)),
            )
            .expect("station live for power-source link");

        // Pre-stage items — a station-free batch; routed through the
        // paired path too (it handles non-station batches as a plain
        // core commit, no spatial mirror).
        let mut batch = SegmentMutationBatch::new();
        batch.slot_add_items(
            factory_core::world::SlotBankIdRef::existing(station_local, SlotBankGeneration::ZERO),
            SlotId(0),
            SUPPLIER_INITIAL_ITEMS,
        );
        spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();

        station_local
    }

    fn add_demander_station(
        universe: &mut Universe,
        spatial: &mut factory_drone::SpatialSim,
        segment_id: SegmentId,
        drone_network: DroneNetworkId,
        coords: GlobalPosition,
    ) {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::demand(ITEM_X, 100)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: coords,
                network_id: drone_network,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();
    }

    /// Builds a two-world drone universe and wraps it in a constructed
    /// [`DedicatedServer`].
    ///
    /// Stations must be committed
    /// through `SpatialSim::commit_segment_batch_paired` on the *same*
    /// `SpatialSim` the scheduler ticks — and the supplier/demander sit
    /// at distinct coordinates, so the spatial `station_index` seed is
    /// load-bearing for the cross-world drone flight. The server is
    /// therefore constructed here (with its fresh `SpatialSim`), the
    /// drone network allocated on it, and the segments + stations
    /// installed through it.
    pub(super) fn build_two_world_drone_server(
        // Restart-only drone pipeline delay (replaces the removed
        // `set_drone_pipeline_delay`); the server is paired at the
        // lead-time floor for it.
        drone_pipeline_delay: factory_types::Ticks,
    ) -> (
        DedicatedServer,
        WorldId,
        WorldId,
        SegmentId,
        SegmentId,
        DroneNetworkId,
    ) {
        let mut universe = Universe::new_sequential();
        let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let cfg = SlotLimitConfigId(0);

        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));

        // The world-A power network feeds the supplier segment's factory;
        // the stations themselves no longer charge from a power network
        // (trip energy is a linked segment power buffer).
        let (sup_node, _sup_net) = add_power_network(&mut universe, world_a, POWER_GEN);

        // Build the segment shells (station-empty); they are installed
        // through the server's `SpatialSim` below.
        let supplier_seg = build_push_supplier_segment(SegmentId::new(0, 0), sup_node, cfg);
        let demander_seg = Segment::with_id(
            SegmentId::new(1, 0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![Storage::new(1000, cfg)],
            ConnectionBufferArrays::new(),
            vec![],
        );

        let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
            universe,
            factory_server::min_apply_latency_floor(drone_pipeline_delay),
            factory_drone::SpatialSim::with_pipeline_delay(drone_pipeline_delay),
        );
        // The drone network rides the
        // server's owned `SpatialSim` — first allocate ⇒
        // deterministic `DroneNetworkId(0)`, the id the stations embed.
        let drone_network = server.spatial_mut().add_drone_network();
        debug_assert_eq!(
            drone_network,
            DroneNetworkId(0),
            "deterministic first DroneNetworkId"
        );

        // Install segments + stations through the server's `SpatialSim`
        // (`add_segment` seeds the `SegmentSpatialState`; the paired
        // station commits mirror the distinct coordinates into the
        // spatial `station_index`).
        let (supplier_seg_id, demander_seg_id) = {
            let (u, s) = server.universe_and_spatial_both_mut();
            let supplier_seg_id = s.add_segment(u, world_a, supplier_seg).unwrap();
            add_push_supplier_station(
                u,
                s,
                supplier_seg_id,
                drone_network,
                GlobalPosition::at_origin(0, 0),
            );
            let demander_seg_id = s.add_segment(u, world_b, demander_seg).unwrap();
            add_demander_station(
                u,
                s,
                demander_seg_id,
                drone_network,
                GlobalPosition::at_origin(80, 0),
            );
            (supplier_seg_id, demander_seg_id)
        };

        (
            server,
            world_a,
            world_b,
            supplier_seg_id,
            demander_seg_id,
            drone_network,
        )
    }

    /// Drives `force_tick()` up to `max_ticks` and stops once a single
    /// mid-Outbound cross-world flight exists in the server's universe.
    /// Returns the captured `(network_id, flight_id)` so the assertion
    /// phase can match the cleanup signal by id.
    fn force_tick_until_outbound_flight(
        server: &mut DedicatedServer,
        max_ticks: Ticks,
    ) -> (DroneNetworkId, FlightId) {
        for _ in 0..max_ticks {
            let _ = server.force_tick();
            let active: Vec<_> = server.spatial().active_flights().collect();
            if active.len() == 1 {
                let af = active[0];
                if server.current_tick() > af.flight.dispatch_tick
                    && server.current_tick() < af.flight.dst_arrival_tick
                {
                    return (af.flight.network_id, af.flight.flight_id);
                }
            }
        }
        panic!(
            "no mid-Outbound flight after {} ticks (active_flights={})",
            max_ticks,
            server.spatial().active_flights().count()
        );
    }

    /// Server emits a per-flight `DemandExpired { Converted }` to a
    /// client subscribed only to the supplier's world, even though the
    /// flight's `demander_segment` is in the world being removed. The
    /// deleted intra-W filter would have dropped this entry; the
    /// A-only client's `SendTick` would not contain it.
    #[test]
    fn cross_world_push_removal_routes_converted_to_supplier_only_client() {
        // The helper returns a
        // constructed `DedicatedServer` — segments + stations are
        // installed through its owned `SpatialSim` (the drone scheduler
        // needs the spatial-side `station_index` correctly seeded for
        // the supplier/demander coordinate split).
        let (mut server, world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY);

        let client_a_only = ClientHandle(1);
        let _ = register_client(&mut server, client_a_only, &[world_a]);

        // Drive the scheduler until we have a single mid-Outbound
        // cross-world flight.
        let (network_id, flight_id) = force_tick_until_outbound_flight(&mut server, 80);

        // Schedule the destructive removal of world B. The cascade runs
        // when the apply tick rolls past `apply_at_tick`.
        let (_handle, _sched_outs) = server
            .schedule_server_universe_mutation(UniverseOp::RemoveWorld { world_id: world_b }, 1)
            .expect("schedule RemoveWorld(B)");

        // Capture SendAddonTick outputs across as many ticks as
        // needed to include the post-apply tick — the cleanup signal
        // rides the addon sibling of the ServerTick produced on the
        // apply tick (`drone_outputs` ride `SpatialTick`/
        // `SendAddonTick`, not `ServerTick`/`SendTick`; the buffer
        // drain still happens at end-of-run before fan-out).
        let mut found_converted = false;
        for _ in 0..3 {
            let outs = server.force_tick();
            for out in &outs {
                if let ServerOutput::SendAddonTick {
                    client,
                    tag,
                    payload,
                } = out
                    && *tag == SPATIAL_ADDON_TAG
                    && *client == client_a_only
                {
                    let spatial = decode_addon_frame::<SpatialTick>(payload).unwrap();
                    for entry in &spatial.drone_outputs.demand_expirations {
                        if entry.flight_id == flight_id && entry.network_id == network_id {
                            assert!(
                                matches!(entry.disposition, FlightDisposition::Converted { .. }),
                                "expected Converted disposition for the A-only client's \
                                 cleanup signal, got {:?}",
                                entry.disposition
                            );
                            found_converted = true;
                        }
                    }
                }
            }
            if found_converted {
                break;
            }
        }
        assert!(
            found_converted,
            "A-only client must receive the per-flight Converted DemandExpired \
             on its ServerTick — the bug would have filtered this entry out at \
             the cascade because demander_segment is in world B"
        );

        // Sanity-check the underlying flight metadata — we wired a
        // genuine PUSH cross-world flight, not a degenerate case.
        // (Active flight may already be cleaned up if the apply ran
        // before we checked; lookup is best-effort. The registry is keyed by
        // `CoreCorrelationId` since, so match by the (network,
        // flight) fields on the entry rather than the former tuple key.)
        if let Some(af) = server
            .spatial()
            .active_flights()
            .find(|af| af.flight.network_id == network_id && af.flight.flight_id == flight_id)
        {
            assert_eq!(af.flight.direction, FlightDirection::Push);
        }

        // Touch a few unused identifiers to keep the lints quiet.
        let _ = (TransportMode::Local, SlotBankId::new(0));
    }
}

// =============================================================================
// Scheduler pipeline — E2E wire-path lockstep
// =============================================================================
//
// Drives the one-tick-deep drone-scheduler pipeline through the REAL
// protocol path: server `SpatialSim::take_outputs()` → `SpatialTick` →
// rkyv encode/decode → client `enqueue_flight_events` / `queue_cancel`
// ingest → lockstep convergence. The `SpatialSim`-level mirror test
// (`factory-drone/tests/drone/pipeline.rs`) hand-feeds the server's
// outputs to a mirror and is structurally blind to wire-path timing
// asymmetries; this module pins, per tick,
// that the per-world core hashes converge across a server, a
// fully-subscribed client, and a supplier-world-only subscriber while
// flights, a same-tick same-slot station remove+add, a
// duplicate-delivery replay, and empty bundles all ride the wire.
//
// A demander-world-only subscriber needs more than this base pipeline:
// the cross-world demand-gen inputs (the capacity scatter) and the
// owner-absent flight-ingest path must also ride the wire. Those cases
// are exercised by the demander-only lockstep tests below.

#[cfg(test)]
mod scheduler_pipeline_wire_lockstep {
    use super::world_removal_cascade_wire_routing::{
        ITEM_X, POWER_GEN, SUPPLIER_INITIAL_ITEMS, TRIP_BUFFER_ENERGY, add_power_network,
        build_push_supplier_segment, build_two_world_drone_server,
    };
    use super::*;
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, Storage};
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::production::FactoryArrays;
    use factory_core::world::SlotBankIdRef;
    use factory_core::world::mutation::SlotBankSpec;
    use factory_core::world::segment::Segment;
    use factory_drone_protocol::SpatialTick;
    use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
    use factory_types::{
        DroneNetworkId, SegmentId, SlotBankId, SlotId, SlotLimitConfigId, Ticks, WorldId,
    };

    /// Wire-delivery counters for the non-vacuity asserts.
    #[derive(Default)]
    struct WireStats {
        flights: usize,
        cancels: usize,
        spatial_ticks: usize,
    }

    /// Deliver server outputs to one client, pushing every
    /// `SpatialTick` payload through a full rkyv encode/decode round
    /// trip (the production wire path — pins that the pipeline's
    /// +1-deep enqueue stamps survive serialization) and asserting the
    /// `SendAddonTick`-before-`SendTick` emit order the client
    /// ingest contract requires. Returns the collected
    /// `ClientOutput`s for the drift-silence assert.
    fn deliver(
        client: &mut NetworkedClient,
        handle: ClientHandle,
        outs: &[ServerOutput],
        stats: &mut WireStats,
    ) -> Vec<ClientOutput> {
        let mut collected = Vec::new();
        let mut saw_spatial_tick = false;
        for out in outs {
            match out {
                ServerOutput::SendWelcome {
                    client: c,
                    assigned_worlds,
                    initial_tick,
                } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveWelcome {
                        assigned_worlds: assigned_worlds.clone(),
                        initial_tick: *initial_tick,
                    }));
                }
                ServerOutput::SendWorldSubscribed { client: c, ack } if *c == handle => {
                    collected
                        .extend(client.process(ClientInput::ReceiveWorldSubscribed(ack.clone())));
                }
                ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveUniverseContext {
                        context: context.clone(),
                    }));
                }
                ServerOutput::SendAddonUniverseCtx {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveAddonUniverseContext {
                        tag: *tag,
                        payload: (**payload).clone(),
                    }));
                }
                ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveWorldSnapshot {
                        bundle: bundle.clone(),
                    }));
                }
                ServerOutput::SendAddonWorldSnapshot {
                    client: c,
                    tag,
                    world,
                    payload,
                } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveAddonWorldSnapshot {
                        tag: *tag,
                        world: *world,
                        payload: payload.clone(),
                    }));
                }
                ServerOutput::ResyncComplete {
                    client: c,
                    at_tick,
                    worlds,
                    assigned_worlds,
                    kind,
                } if *c == handle => {
                    collected.extend(client.process(ClientInput::ReceiveResyncComplete {
                        at_tick: *at_tick,
                        worlds: worlds.clone(),
                        assigned_worlds: assigned_worlds.clone(),
                        kind: *kind,
                    }));
                }
                ServerOutput::SendAddonTick {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    saw_spatial_tick = true;
                    stats.spatial_ticks += 1;
                    // The wire now carries the typed `SpatialTick`
                    // already rkyv-encoded into `payload`; decoding it
                    // back IS the archive→deserialize round trip the
                    // assertion needs (a stamp or ref that doesn't
                    // survive would diverge the hashes below). Read the
                    // stats off the decoded value, then forward the
                    // original bytes unchanged (move, don't re-encode).
                    let decoded =
                        decode_addon_frame::<SpatialTick>(payload).expect("decode SpatialTick");
                    stats.flights += decoded.drone_outputs.flights.len();
                    stats.cancels += decoded.drone_outputs.demand_expirations.len();
                    collected.extend(client.process(ClientInput::ReceiveAddonTick {
                        tag: *tag,
                        payload: payload.clone(),
                    }));
                }
                ServerOutput::SendTick {
                    client: c,
                    tick,
                    segment_mutations_applied,
                    world_mutations_applied,
                    world_checksums,
                } if *c == handle => {
                    assert!(
                        saw_spatial_tick,
                        "SendSpatialTick must precede SendTick for {handle:?} at tick {tick} \
                         (the client ingests drone outputs before the core tick advances)",
                    );
                    collected.extend(client.process(ClientInput::ReceiveTick {
                        tick: *tick,
                        segment_mutations_applied: segment_mutations_applied.clone(),
                        world_mutations_applied: world_mutations_applied.clone(),
                        world_checksums: world_checksums.clone(),
                    }));
                }
                ServerOutput::BroadcastSegmentMutationScheduled {
                    recipients,
                    scheduled,
                } if recipients.contains(&handle) => {
                    collected.extend(client.process(ClientInput::ReceiveSegmentMutationScheduled(
                        scheduled.clone(),
                    )));
                }
                _ => {}
            }
        }
        collected
    }

    fn assert_no_resync_request(outputs: &[ClientOutput], who: &str, tick: Ticks) {
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::RequestResync { .. })),
            "{who} requested a resync at tick {tick} — its local state diverged from a \
             server-broadcast checksum",
        );
    }

    /// Total `capacity_updates` carried on the SpatialTick(s) addressed to
    /// `handle` in `outs` (0 if none). Lets the materializing-window test
    /// observe when the carrier is actively shipping to a partial subscriber
    /// (so the subscribe lands while capacity overlaps the window).
    fn carrier_updates_to(outs: &[ServerOutput], handle: ClientHandle) -> usize {
        let mut n = 0;
        for o in outs {
            if let ServerOutput::SendAddonTick {
                client,
                tag,
                payload,
            } = o
                && *client == handle
                && *tag == factory_drone::SPATIAL_ADDON_TAG
            {
                let spatial =
                    factory_addon_types::decode_addon_frame::<SpatialTick>(payload).unwrap();
                n += spatial.capacity_updates.len();
            }
        }
        n
    }

    /// The end-to-end pin: ~150 ticks of cross-segment PUSH drone
    /// traffic through real encode/decode with `drone_pipeline_delay = 3`
    /// (a real pipeline window), a same-tick same-slot demander
    /// remove+add interleaved mid-flight (the in-flight trip cancels
    /// over the wire, the reused slot's
    /// generation gates stale stamped events identically on both
    /// peers), and a full duplicate redelivery of one (SpatialTick,
    /// ServerTick) pair (replay rejection via the
    /// `last_drone_apply_tick` cursor). Per-tick `world_state_hash`
    /// equality across all three participants is the oracle — a
    /// flight effect applying at different ticks on any peer, a stamp
    /// broken by serialization, or a replay double-apply diverges it
    /// at that tick.
    #[test]
    fn pipeline_wire_lockstep_with_mid_stream_station_swap() {
        // A real pipeline window: decide@N enqueues at N+1, applies at
        // enqueue+delay. The delay is restart-only config, set at server
        // construction so the resync context ships the same delay to the
        // mirrors.
        let (mut server, world_a, world_b, sup_seg, dem_seg, drone_net) =
            build_two_world_drone_server(3);

        // FULL subscribes to both worlds (full lockstep oracle); SUB
        // to the supplier world only — its deliveries pin the
        // per-world bucketing + per-flight broadcast filter, including
        // the supplier-side copy of the mid-stream cancel.
        let full_handle = ClientHandle(1);
        let sub_handle = ClientHandle(2);
        let mut full = NetworkedClient::new();
        let mut sub = NetworkedClient::new();
        full.set_client_id(factory_protocol::ClientId(full_handle.0));
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut full_stats = WireStats::default();
        let mut sub_stats = WireStats::default();

        for (handle, client, stats, worlds) in [
            (
                full_handle,
                &mut full,
                &mut full_stats,
                vec![world_a, world_b],
            ),
            (sub_handle, &mut sub, &mut sub_stats, vec![world_a]),
        ] {
            let outs = register_client(&mut server, handle, &worlds);
            deliver(client, handle, &outs, stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(client, handle, &outs, stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: handle,
                tick: current,
            });
        }

        // Joined in lockstep.
        assert_eq!(
            full.universe().world_state_hash(world_a),
            server.universe().world_state_hash(world_a),
        );
        assert_eq!(
            full.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );
        assert_eq!(
            sub.universe().world_state_hash(world_a),
            server.universe().world_state_hash(world_a),
        );

        let mut mutation_tick: Option<Ticks> = None;
        let mut replay_done = false;

        for _ in 0..150 {
            // Mid-stream station swap, triggered on the first tick
            // with an airborne flight so stamped events for the old
            // slot are genuinely in the pipeline. Remove and re-add
            // ride two REQUESTS applied back-to-back on the same tick
            // (adds run before removes WITHIN a batch, so a single
            // batch would not reuse the slot).
            if mutation_tick.is_none() && server.spatial().active_flights().count() > 0 {
                let remove = SegmentMutationRequest {
                    request_id: 100,
                    segment_id: dem_seg,
                    operations: vec![SegmentOp::RemoveSlotBank {
                        bank: SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO),
                        cascade: true,
                    }],
                };
                let re_add = SegmentMutationRequest {
                    request_id: 101,
                    segment_id: dem_seg,
                    operations: vec![SegmentOp::AddSlotBank {
                        // Replicates the fixture's demander spec — the
                        // reused slot picks up generation 1.
                        spec: SlotBankSpec {
                            config: SlotBankConfig::new(
                                vec![SlotConfig::demand(ITEM_X, 100)],
                                SlotLimitConfigId(0),
                            ),
                            seed: factory_spatial::TransportSeed {
                                coordinates: GlobalPosition::at_origin(80, 0),
                                network_id: drone_net,
                                local_drones: DroneModeConfig::default(),
                                global_drones: DroneModeConfig::default(),
                            },
                        },
                    }],
                };
                // Restock the supplier alongside the swap: the
                // removal converts the in-flight trip (cargo lost by
                // contract) and the first flight may have committed
                // the whole pre-staged stock, so without a restock no
                // post-swap flight could ever dispatch.
                let restock = SegmentMutationRequest {
                    request_id: 102,
                    segment_id: sup_seg,
                    operations: vec![SegmentOp::SlotAddItems {
                        bank: SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO),
                        slot: SlotId(0),
                        quantity: 100,
                    }],
                };
                for request in [remove, re_add, restock] {
                    let outs = server.process(ServerInput::ClientMutation {
                        client: full_handle,
                        request,
                    });
                    deliver(&mut full, full_handle, &outs, &mut full_stats);
                    deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
                }
                mutation_tick = Some(server.current_tick());
            }

            for handle in [full_handle, sub_handle] {
                let current = server.current_tick();
                let _ = server.process(ServerInput::ClientTickAck {
                    client: handle,
                    tick: current,
                });
            }
            let outs = server.force_tick();
            let full_outputs = deliver(&mut full, full_handle, &outs, &mut full_stats);
            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let tick = server.current_tick();
            assert_no_resync_request(&full_outputs, "full client", tick);
            assert_no_resync_request(&sub_outputs, "sub client", tick);

            // Replay probe (once, shortly after the swap): re-deliver
            // the SAME tick's SpatialTick. Replay rejection is
            // bundle-level by contract — the `last_drone_apply_tick`
            // cursor (which advanced even on empty bundles) drops the
            // stale bundle; `ReceiveTick` is deliberately not
            // re-delivered (an ordered transport cannot duplicate it,
            // and it carries no replay gate). The convergence asserts
            // below catch any double-apply.
            if !replay_done && mutation_tick.is_some_and(|t| tick >= t + 10) {
                let replayed_spatial: Vec<ServerOutput> = outs
                    .iter()
                    .filter(|o| matches!(o, ServerOutput::SendAddonTick { client: c, .. } if *c == full_handle))
                    .cloned()
                    .collect();
                assert_eq!(
                    replayed_spatial.len(),
                    1,
                    "exactly one SpatialTick per tick"
                );
                let mut replay_stats = WireStats::default();
                let replay_outputs =
                    deliver(&mut full, full_handle, &replayed_spatial, &mut replay_stats);
                assert_no_resync_request(&replay_outputs, "full client (replay)", tick);
                replay_done = true;
            }

            // The per-tick oracle.
            assert_eq!(
                full.universe().world_state_hash(world_a),
                server.universe().world_state_hash(world_a),
                "full client world-A hash diverged at tick {tick}",
            );
            assert_eq!(
                full.universe().world_state_hash(world_b),
                server.universe().world_state_hash(world_b),
                "full client world-B hash diverged at tick {tick}",
            );
            assert_eq!(
                sub.universe().world_state_hash(world_a),
                server.universe().world_state_hash(world_a),
                "sub client world-A hash diverged at tick {tick}",
            );
        }

        // Non-vacuity: the run must have exercised what it claims to.
        let mutation_tick =
            mutation_tick.expect("no flight ever dispatched — the fixture never fed the pipeline");
        assert!(replay_done, "replay probe never ran (run too short?)");
        assert!(
            full_stats.flights >= 2,
            "expected flight wire traffic both before and after the station swap \
             (saw {} FlightInfo entries; swap at tick {mutation_tick})",
            full_stats.flights,
        );
        assert!(
            full_stats.cancels >= 1,
            "the station swap must cancel the in-flight trip over the wire",
        );
        assert!(
            sub_stats.flights >= 1,
            "the supplier-only subscriber must receive the cross-segment flight's \
             FlightInfo via the per-flight broadcast filter",
        );
        assert!(
            sub_stats.cancels >= 1,
            "the supplier-only subscriber must receive the swap's cancel via the \
             per-flight broadcast filter (the D6-symmetric routing)",
        );
        assert_eq!(
            full_stats.spatial_ticks, sub_stats.spatial_ticks,
            "every tick ships a SpatialTick to every client (empty bundles advance \
             the replay cursor)",
        );
    }

    /// Adds a NON-push supplier station (`push_enabled=false`, **0
    /// drones**) + pre-staged items: the supplier does NOT own drones and
    /// cannot push, so in a PULL fixture it is the NON-owner endpoint
    /// (`dst`). The `Withdraw` is the held effect a supplier-world-only
    /// subscriber must apply on the owner-absent path.
    fn add_pull_supplier_station(
        universe: &mut Universe,
        spatial: &mut factory_drone::SpatialSim,
        segment_id: SegmentId,
        drone_network: DroneNetworkId,
        coords: GlobalPosition,
    ) -> SlotBankId {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM_X, 100, false)], // push_enabled=false
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: coords,
                network_id: drone_network,
                // 0 drones — the supplier is NOT the PULL owner.
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();
        let station_local = result.added_slot_banks[0].as_ref().unwrap().0;

        let mut batch = SegmentMutationBatch::new();
        batch.slot_add_items(
            SlotBankIdRef::existing(station_local, SlotBankGeneration::ZERO),
            SlotId(0),
            SUPPLIER_INITIAL_ITEMS,
        );
        spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();
        station_local
    }

    /// Adds a demander station that **owns `drones` local drones** → the
    /// PULL owner (it dispatches its own drone to fetch cargo). A charged
    /// segment power buffer linked as its `power_source` backs
    /// the round-trip energy cost the PULL owner pays at dispatch.
    fn add_pull_demander_station(
        universe: &mut Universe,
        spatial: &mut factory_drone::SpatialSim,
        segment_id: SegmentId,
        drone_network: DroneNetworkId,
        coords: GlobalPosition,
        drones: u16,
    ) {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::demand(ITEM_X, 100)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: coords,
                network_id: drone_network,
                // N drones — the demander OWNS the drones ⇒ PULL owner.
                local_drones: DroneModeConfig::new(drones),
                global_drones: DroneModeConfig::default(),
            },
        });
        batch.add_power_buffer(TRIP_BUFFER_ENERGY, 0);
        let result = spatial
            .commit_segment_batch_paired(universe, segment_id, batch)
            .unwrap()
            .unwrap();
        let station_local = result.added_slot_banks[0].as_ref().unwrap().0;
        let (buffer, generation) = result.added_power_buffers[0].expect("power-buffer add");
        {
            let seg_arc = universe.segment(segment_id).unwrap();
            let mut seg = seg_arc.lock().unwrap();
            seg.power_buffer_arrays_mut()
                .add_charge(buffer, TRIP_BUFFER_ENERGY);
        }
        spatial
            .apply_station_power_source_change(
                universe,
                segment_id,
                station_local,
                Some((buffer, generation)),
            )
            .expect("station live for power-source link");
    }

    /// PULL flip of [`build_two_world_drone_server`]: the supplier
    /// (world_a) is the NON-owner (`push_enabled=false`, 0 drones) and the
    /// demander (world_b) OWNS the drones ⇒ PULL flights with owner =
    /// demander = world_b. A client subscribed to world_a (the supplier
    /// world) only therefore holds the NON-owner endpoint — the
    /// owner-absent ingest path. The supplier still has a factory + belt +
    /// storage feeding it and pre-staged stock, so PULL flights have cargo
    /// to fetch.
    #[allow(clippy::type_complexity)]
    fn build_two_world_drone_server_pull(
        drone_pipeline_delay: factory_types::Ticks,
        demander_drones: u16,
    ) -> (
        DedicatedServer,
        WorldId,
        WorldId,
        SegmentId,
        SegmentId,
        DroneNetworkId,
    ) {
        let mut universe = Universe::new_sequential();
        let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let cfg = SlotLimitConfigId(0);

        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));

        // World-A power feeds the supplier factory; station trip energy is
        // a linked segment power buffer, not a power network.
        let (sup_node, _sup_net) = add_power_network(&mut universe, world_a, POWER_GEN);

        // Supplier segment shell (factory + storage + belt) — reused from
        // the PUSH fixture; the PULL flip is entirely in the station specs.
        let supplier_seg = build_push_supplier_segment(SegmentId::new(0, 0), sup_node, cfg);
        let demander_seg = Segment::with_id(
            SegmentId::new(1, 0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![Storage::new(1000, cfg)],
            ConnectionBufferArrays::new(),
            vec![],
        );

        let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
            universe,
            factory_server::min_apply_latency_floor(drone_pipeline_delay),
            factory_drone::SpatialSim::with_pipeline_delay(drone_pipeline_delay),
        );
        let drone_network = server.spatial_mut().add_drone_network();
        debug_assert_eq!(
            drone_network,
            DroneNetworkId(0),
            "deterministic first DroneNetworkId"
        );

        let (supplier_seg_id, demander_seg_id) = {
            let (u, s) = server.universe_and_spatial_both_mut();
            let supplier_seg_id = s.add_segment(u, world_a, supplier_seg).unwrap();
            add_pull_supplier_station(
                u,
                s,
                supplier_seg_id,
                drone_network,
                GlobalPosition::at_origin(0, 0),
            );
            let demander_seg_id = s.add_segment(u, world_b, demander_seg).unwrap();
            add_pull_demander_station(
                u,
                s,
                demander_seg_id,
                drone_network,
                GlobalPosition::at_origin(80, 0),
                demander_drones,
            );
            (supplier_seg_id, demander_seg_id)
        };

        (
            server,
            world_a,
            world_b,
            supplier_seg_id,
            demander_seg_id,
            drone_network,
        )
    }

    /// Wire-lockstep sibling of
    /// [`pipeline_wire_lockstep_with_mid_stream_station_swap`] — but on a
    /// **PULL** fixture so the supplier is the NON-owner and a
    /// supplier-world-only subscriber holds the non-owner endpoint.
    ///
    /// The existing swap test runs PUSH, where supplier == owner, so the
    /// owner-absent path never bites a supplier-only subscriber. Here
    /// the demander (world_b) owns the drones ⇒ PULL flights with owner =
    /// demander; the world_a (supplier) subscriber receives each PULL
    /// flight (the per-flight broadcast filter ships to clients covering
    /// EITHER endpoint world) with its owner segment absent. Without the
    /// fix `enqueue_flight_events` would wholesale-`return` on the
    /// absent owner and drop the held supplier `Withdraw`, diverging the
    /// subscriber's world-A hash from the server's. With the fix the
    /// owner-side work is skipped and the held `Withdraw` falls through, so
    /// the per-tick world-A oracle holds.
    ///
    /// Focused on the supplier-only PULL convergence: no mid-stream swap,
    /// no replay probe. Non-vacuity is pinned by (a) a real flight
    /// dispatching on the server and (b) the subscriber receiving ≥1
    /// `FlightInfo` over the wire (so the held `Withdraw` was actually
    /// exercised).
    #[test]
    fn pipeline_wire_lockstep_pull_supplier_only_converges() {
        // A real pipeline window (delay = 3). Demander owns 4 drones ⇒ PULL.
        let (mut server, world_a, _world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server_pull(3, 4);

        let sub_handle = ClientHandle(2);
        let mut sub = NetworkedClient::new();
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut sub_stats = WireStats::default();

        // Subscribe the one client to world_a (the supplier world) ONLY —
        // it holds the NON-owner endpoint of every PULL flight.
        {
            let outs = register_client(&mut server, sub_handle, &[world_a]);
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: sub_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
        }

        // Joined in lockstep on world_a.
        assert_eq!(
            sub.universe().world_state_hash(world_a),
            server.universe().world_state_hash(world_a),
        );

        let mut saw_dispatch = false;

        for _ in 0..120 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let tick = server.current_tick();

            // A real PULL flight dispatched on the server at some tick.
            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }

            assert_no_resync_request(&sub_outputs, "sub", tick);

            // The per-tick oracle: the supplier-only PULL subscriber's
            // world-A hash tracks the server's. Without the owner-absent
            // fall-through, the wholesale return would drop the held supplier
            // `Withdraw` and diverge.
            assert_eq!(
                sub.universe().world_state_hash(world_a),
                server.universe().world_state_hash(world_a),
                "supplier-only PULL subscriber world-A hash diverged at tick {tick} (GH #164 M2)"
            );
        }

        // Non-vacuity: a genuine cross-world PULL flight dispatched on the
        // server, and the supplier-only subscriber received its FlightInfo
        // over the wire — so the held supplier `Withdraw` (owner absent)
        // was really exercised, not skipped.
        assert!(
            saw_dispatch,
            "no PULL flight ever dispatched on the server — the fixture never fed the pipeline \
             (check demander drones / energy / supplier stock)",
        );
        assert!(
            sub_stats.flights >= 1,
            "the supplier-only PULL subscriber must receive ≥1 cross-world FlightInfo via the \
             per-flight broadcast filter (saw {}) — without it the held Withdraw is never \
             exercised and the convergence assert would be vacuous",
            sub_stats.flights,
        );
    }

    /// A client subscribed to ONLY the DEMANDER
    /// world of a cross-world PUSH route converges its per-world hash.
    ///
    /// This is the demander-world-only subscription shape. The demander
    /// world (world_b) holds the non-owner endpoint: the owner-absent
    /// fall-through delivers the held `Deposit`/`DeliveryCleanup`, and the
    /// supplier's capacity (the supplier lives in the UNHELD world_a) rides the
    /// `SpatialTick.capacity_updates` carrier so the demander's local
    /// demand-gen reproduces the server's `reserved_incoming`. Without the
    /// carrier the demander never sees a supplier, generates no demand, and
    /// its world_b hash (core `reserved_incoming` + the spatial supplier
    /// sub-cache) diverges within ~12 ticks.
    #[test]
    fn pipeline_wire_lockstep_demander_only_converges() {
        // PUSH fixture: world_a = supplier (= owner), world_b = demander.
        let (mut server, _world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(3);

        let sub_handle = ClientHandle(2);
        let mut sub = NetworkedClient::new();
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut sub_stats = WireStats::default();

        // Subscribe the one client to world_b (the DEMANDER world) ONLY — it
        // holds the non-owner endpoint of every PUSH flight, and its demander
        // depends on the carrier for the unheld world_a supplier's capacity.
        {
            let outs = register_client(&mut server, sub_handle, &[world_b]);
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: sub_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
        }

        // Joined in lockstep on world_b.
        assert_eq!(
            sub.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );

        let mut saw_dispatch = false;

        for _ in 0..120 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let tick = server.current_tick();

            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }

            assert_no_resync_request(&sub_outputs, "sub", tick);

            // The per-tick oracle: the demander-only subscriber's world-B hash
            // tracks the server's. Without the carrier the demander's
            // demand-gen never fires (no visible supplier) and this diverges.
            assert_eq!(
                sub.universe().world_state_hash(world_b),
                server.universe().world_state_hash(world_b),
                "demander-only subscriber world-B hash diverged at tick {tick} (GH #164 M1+M2)"
            );
        }

        // Non-vacuity: a real cross-world PUSH flight dispatched on the server
        // (so the carrier-fed demand-gen actually fired) and the demander-only
        // subscriber received its FlightInfo + held Deposit over the wire.
        assert!(
            saw_dispatch,
            "no PUSH flight ever dispatched — the demander's carrier-fed demand-gen never fired \
             (the carrier is the thing under test)",
        );
        assert!(
            sub_stats.flights >= 1,
            "the demander-only subscriber must receive ≥1 cross-world FlightInfo (saw {}) — \
             without the M1 carrier the demander generates no demand and this run is vacuous",
            sub_stats.flights,
        );
    }

    /// Carrier EXACTNESS (§10.4 test 3): a FULLY-subscribed client
    /// with no pending materializations receives an EMPTY `capacity_updates`
    /// every tick — it holds (regenerates) every supplier world locally, so
    /// shipping any update would double-count into its `local ⧺ wire` scatter.
    /// Pins the complement filter's "materialized ⇒ don't ship" arm and the
    /// no-over-ship property the per-tick convergence asserts can't isolate.
    #[test]
    fn pipeline_wire_lockstep_full_subscriber_empty_capacity_carrier() {
        let (mut server, world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(3);

        let full_handle = ClientHandle(1);
        let mut full = NetworkedClient::new();
        full.set_client_id(factory_protocol::ClientId(full_handle.0));
        let mut full_stats = WireStats::default();
        {
            let outs = register_client(&mut server, full_handle, &[world_a, world_b]);
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: full_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
        }

        let mut saw_dispatch = false;
        for _ in 0..60 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let tick = server.current_tick();
            // Every SpatialTick to the full client carries an EMPTY carrier.
            for o in &outs {
                if let ServerOutput::SendAddonTick {
                    client,
                    tag,
                    payload,
                } = o
                    && *client == full_handle
                {
                    assert_eq!(*tag, factory_drone::SPATIAL_ADDON_TAG);
                    let spatial =
                        factory_addon_types::decode_addon_frame::<SpatialTick>(payload).unwrap();
                    assert!(
                        spatial.capacity_updates.is_empty(),
                        "fully-subscribed client got a non-empty capacity carrier ({} updates) \
                         at tick {tick} — every supplier world is materialized, so shipping any \
                         double-counts",
                        spatial.capacity_updates.len(),
                    );
                }
            }
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }
        }

        assert!(
            saw_dispatch,
            "fixture never dispatched a flight — empty-carrier assert would be vacuous",
        );
        // The full client stays converged on both worlds (no double-apply).
        assert_eq!(
            full.universe().world_state_hash(world_a),
            server.universe().world_state_hash(world_a),
        );
        assert_eq!(
            full.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );
    }

    /// Drone-multi-world coverage — the SPATIAL (drone-fleet) hash
    /// converges client↔server over the wire under cross-world PULL traffic.
    ///
    /// Every other wire-lockstep test in this module asserts only the CORE
    /// per-world hash (`universe().world_state_hash`); none assert
    /// `SpatialSim::world_state_hash`, which folds the per-segment
    /// `SegmentSpatialState` — the per-station `in_flight_*_drones` counters
    /// and drone reservoir the core hash does NOT carry. A PULL fixture puts
    /// the owner (the drone-owning demander) in world_b; a FULL subscriber
    /// holds both worlds (not the demander-only shape), so its spatial
    /// fleet state must track the server's at every tick across a flight's
    /// dispatch → deliver → return lifecycle: the owner's `in_flight` counter
    /// rises on dispatch and decrements on the wire-routed `Return`, in
    /// lockstep. Closes the spatial-hash gap the deferred
    /// drone-multi-world cases left — cases 1/2/4 (no-double-deliver,
    /// per-flight partial-subscriber filter, sustained cross-world hash
    /// lockstep) already ride the existing per-tick core-hash oracle here and
    /// in `world_removal_cascade_wire_routing`.
    #[test]
    fn pull_owner_in_flight_spatial_hash_converges_via_wire() {
        // PULL fixture: demander (world_b) owns 4 drones ⇒ it is the flight
        // owner; the supplier (world_a) is the non-owner endpoint.
        let (mut server, world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server_pull(3, 4);

        let full_handle = ClientHandle(1);
        let mut full = NetworkedClient::new();
        full.set_client_id(factory_protocol::ClientId(full_handle.0));
        let mut full_stats = WireStats::default();
        {
            let outs = register_client(&mut server, full_handle, &[world_a, world_b]);
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: full_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
        }

        // Joined in lockstep on BOTH the core and the spatial (drone-fleet)
        // hash, for both worlds.
        for w in [world_a, world_b] {
            assert_eq!(
                full.universe().world_state_hash(w),
                server.universe().world_state_hash(w),
                "core hash mismatch on join for {w:?}",
            );
            assert_eq!(
                full.spatial().world_state_hash(full.universe(), w),
                server.spatial().world_state_hash(server.universe(), w),
                "spatial (drone-fleet) hash mismatch on join for {w:?}",
            );
        }

        let mut saw_dispatch = false;
        for _ in 0..140 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let full_outputs = deliver(&mut full, full_handle, &outs, &mut full_stats);
            let tick = server.current_tick();

            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }
            assert_no_resync_request(&full_outputs, "full", tick);

            for w in [world_a, world_b] {
                // Baseline: the core oracle every other test in this module
                // already pins.
                assert_eq!(
                    full.universe().world_state_hash(w),
                    server.universe().world_state_hash(w),
                    "core hash diverged for {w:?} at tick {tick}",
                );
                // The new oracle: the spatial (drone-fleet) hash — folds the
                // per-station in_flight_*_drones counters + reservoir the core
                // hash omits. A flight effect (dispatch increment / wire-routed
                // Return decrement) applying off-by-a-tick on the client, or a
                // dropped Return, diverges this at that tick.
                assert_eq!(
                    full.spatial().world_state_hash(full.universe(), w),
                    server.spatial().world_state_hash(server.universe(), w),
                    "spatial (drone-fleet) hash diverged for {w:?} at tick {tick} — the \
                     client's in_flight/reservoir state did not track the server's over the wire",
                );
            }
        }

        // Non-vacuity: a real cross-world PULL flight dispatched on the server
        // (so the owner's in_flight counter actually moved through a full
        // dispatch → return cycle) and the full subscriber received its
        // FlightInfo over the wire — without which the spatial-hash equality
        // above would be trivially true.
        assert!(
            saw_dispatch,
            "no PULL flight dispatched — the fixture never fed the pipeline \
             (check demander drones / energy / supplier stock)",
        );
        assert!(
            full_stats.flights >= 1,
            "the full subscriber received no FlightInfo over the wire (saw {}) — the \
             spatial-hash convergence assert would be vacuous",
            full_stats.flights,
        );
    }

    /// A `RemoveDroneNetwork` scheduled while a cross-world PULL flight is
    /// mid-air: the structural drop lands at the same tick on both peers, the
    /// straddling flight completes untouched via its pre-enqueued segment
    /// events on BOTH peers (core + spatial per-world hashes stay equal every
    /// tick through delivery), and the owner's drone reservoir is restored at
    /// `Return` — the wire-level leg of the in-flight-completes-untouched
    /// contract, exercising the mirror's drop-with-live-flights path.
    #[test]
    fn remove_network_with_straddling_flight_converges_via_wire() {
        use factory_drone::mutation::SpatialUniverseOp;
        use factory_types::TransportMode;

        const DEMANDER_DRONES: u16 = 4;
        let (mut server, world_a, world_b, _sup_seg, dem_seg, drone_net) =
            build_two_world_drone_server_pull(3, DEMANDER_DRONES);

        let full_handle = ClientHandle(1);
        let mut full = NetworkedClient::new();
        full.set_client_id(factory_protocol::ClientId(full_handle.0));
        let mut full_stats = WireStats::default();
        {
            let outs = register_client(&mut server, full_handle, &[world_a, world_b]);
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: full_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut full, full_handle, &outs, &mut full_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
        }

        // The PULL owner's (demander's) reservoir, on either peer. The fixture
        // parks its drones in Local mode (both stations share the global
        // origin position; only their local coords differ).
        let reservoir = |spatial: &factory_drone::SpatialSim| -> u16 {
            spatial
                .segment_spatial(dem_seg)
                .expect("demander spatial present")
                .lock()
                .expect("spatial lock")
                .station_index()
                .available_drones_for_mode(SlotBankId::new(0), TransportMode::Local)
        };

        // Reservoir baseline (post-join, pre-flight): the restore assert below
        // is against this, so it cannot silently pass on a mis-aimed accessor.
        let baseline = reservoir(server.spatial());
        assert!(
            baseline > 0,
            "arrangement: the PULL owner's Global reservoir must be non-zero at rest \
             (got 0 — wrong station/mode read?)",
        );
        let mut removed = false;
        let mut saw_mid_flight_removed_state = false;
        let mut saw_reservoir_dip = false;
        for _ in 0..160 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: full_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let full_outputs = deliver(&mut full, full_handle, &outs, &mut full_stats);
            let tick = server.current_tick();
            assert_no_resync_request(&full_outputs, "full", tick);

            // First mid-air sighting: schedule the remove (gen read from the
            // live sidecar) and deliver its broadcast.
            if !removed && server.spatial().active_flights().count() > 0 {
                let generation = server.spatial().drone_network_generations()[0];
                let (_h, o) = server
                    .schedule_server_spatial_universe_mutation(
                        SpatialUniverseOp::RemoveDroneNetwork {
                            network_id: drone_net,
                            generation,
                        },
                        1,
                    )
                    .expect("schedule RemoveDroneNetwork mid-flight");
                // This module's `deliver` routes tick/resync frames only —
                // route the scheduled broadcast explicitly.
                for out in &o {
                    if let ServerOutput::BroadcastAddonScheduled {
                        recipients,
                        tag,
                        payload,
                    } = out
                        && recipients.contains(&full_handle)
                    {
                        let _ = full.process(ClientInput::ReceiveAddonScheduled {
                            tag: *tag,
                            payload: payload.clone(),
                        });
                    }
                }
                removed = true;
            }
            if removed
                && server.spatial().drone_network_count() == 0
                && server.spatial().active_flights().count() > 0
            {
                // The straddle is real: the network is gone while the flight
                // still flies.
                saw_mid_flight_removed_state = true;
            }
            if reservoir(server.spatial()) < baseline {
                // A drone is genuinely out — the restore assert below is
                // non-vacuous.
                saw_reservoir_dip = true;
            }

            for w in [world_a, world_b] {
                assert_eq!(
                    full.universe().world_state_hash(w),
                    server.universe().world_state_hash(w),
                    "core hash diverged for {w:?} at tick {tick} across the remove",
                );
                assert_eq!(
                    full.spatial().world_state_hash(full.universe(), w),
                    server.spatial().world_state_hash(server.universe(), w),
                    "spatial hash diverged for {w:?} at tick {tick} — the straddling \
                     flight did not complete identically across the remove",
                );
            }
        }

        // Non-vacuity + end-state: the remove landed mid-flight on both peers,
        // the flight completed (registry self-cleaned), and the owner's
        // reservoir was restored at Return — identically on both peers.
        assert!(
            removed,
            "no flight ever dispatched — the fixture never fed the pipeline"
        );
        assert!(
            saw_mid_flight_removed_state,
            "the remove never straddled a live flight (window missed — the assert \
             set above would not have exercised the drop-with-live-flights path)",
        );
        assert_eq!(server.spatial().drone_network_count(), 0);
        assert_eq!(full.spatial().drone_network_count(), 0);
        assert_eq!(
            server.spatial().active_flights().count(),
            0,
            "the straddling flight completed and its registry row self-cleaned",
        );
        assert!(
            saw_reservoir_dip,
            "arrangement: the reservoir never dipped — no drone was ever out, so the \
             restore assert would be vacuous",
        );
        assert_eq!(
            reservoir(server.spatial()),
            baseline,
            "the owner's reservoir restored at Return despite the removed network",
        );
        assert_eq!(
            reservoir(full.spatial()),
            baseline,
            "the owner's reservoir restored at Return on the mirror too",
        );
    }

    /// A DEMANDER-only partial subscriber that issues
    /// a MID-STREAM resync — taken *after* cross-world capacity is already
    /// flowing over the carrier — lands byte-identical world-B caches from the
    /// resync bundle and stays converged afterward.
    ///
    /// The headline `..._demander_only_converges` only resyncs at join (tick 0,
    /// before any broadcast). This extends that leg to a resync taken
    /// mid-flight: the resync re-arms `materializing_worlds[world_b]` while the
    /// UNHELD world-A supplier keeps feeding the carrier, and the demander's
    /// `reserved_incoming` is re-seeded from the bundle then re-fed by the
    /// carrier without a double-apply or a stranded supplier-cache row.
    #[test]
    fn pipeline_wire_lockstep_demander_only_midstream_resync_converges() {
        // PUSH fixture: world_a = supplier (= owner), world_b = demander.
        let (mut server, _world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(3);

        let sub_handle = ClientHandle(2);
        let mut sub = NetworkedClient::new();
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut sub_stats = WireStats::default();

        // Join: subscribe to the DEMANDER world (world_b) only.
        {
            let outs = register_client(&mut server, sub_handle, &[world_b]);
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: sub_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
        }
        assert_eq!(
            sub.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );

        let mut saw_dispatch = false;
        let mut resynced = false;

        for i in 0..120 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let tick = server.current_tick();

            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }
            assert_no_resync_request(&sub_outputs, "sub", tick);

            // Mid-stream resync, once capacity is genuinely flowing (a flight
            // has dispatched) and we are well past join. Re-ships world_b's
            // bundle at `at_tick = current` (immediate apply on the client,
            // already at the same tick) and re-arms materializing_worlds.
            if !resynced && saw_dispatch && i >= 40 {
                let outs = server.process(ServerInput::ClientRequestResync {
                    client: sub_handle,
                    at_tick: server.current_tick(),
                    local_checksum: None,
                    world_subset: None,
                });
                // Non-vacuity: the resync actually shipped a world bundle.
                assert!(
                    outs.iter().any(|o| matches!(
                        o,
                        ServerOutput::SendWorldSnapshot { client, .. } if *client == sub_handle
                    )),
                    "mid-stream resync shipped no world bundle at tick {tick}",
                );
                let r = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
                assert_no_resync_request(&r, "sub(resync)", tick);
                resynced = true;
                // Byte-identical: world-B lands verbatim from the bundle.
                assert_eq!(
                    sub.universe().world_state_hash(world_b),
                    server.universe().world_state_hash(world_b),
                    "world-B caches not byte-identical right after mid-stream resync at tick {tick}",
                );
            }

            // Per-tick oracle: converged across (and after) the resync.
            assert_eq!(
                sub.universe().world_state_hash(world_b),
                server.universe().world_state_hash(world_b),
                "demander-only subscriber world-B hash diverged at tick {tick} (GH #180 #5)"
            );
        }

        assert!(
            saw_dispatch,
            "no PUSH flight ever dispatched — the carrier-fed demand-gen never fired",
        );
        assert!(resynced, "mid-stream resync never triggered — run vacuous");
        assert!(
            sub_stats.flights >= 1,
            "demander-only subscriber received no FlightInfo (saw {}) — carrier path not exercised",
            sub_stats.flights,
        );
    }

    /// A client holding the DEMANDER
    /// world subscribes to the unheld SUPPLIER world MID-STREAM, while capacity
    /// is actively flowing over the carrier.
    ///
    /// This is the only case that exercises the `source_tick == at_tick`
    /// equal-boundary idempotent-duplicate and the add-only `materializing_worlds`
    /// populate *with capacity present* — every other test subscribes at tick 0,
    /// before the first broadcast, so the window and capacity never overlap.
    ///
    /// Asserts: (a) the held demander world never diverges across the handoff
    /// (the carrier keeps feeding world_b's demand-gen through the bundle's
    /// `at_tick` while world_a materializes, and the supplier capacity that
    /// rides both the bundle and the carrier at the equal boundary is not
    /// double-counted); (b) the newly-subscribed supplier world lands verbatim
    /// from the bundle and converges; (c) once world_a is materialized the
    /// client is a full subscriber and its carrier goes empty (world_a is
    /// regenerated locally, not shipped).
    #[test]
    fn pipeline_wire_lockstep_subscribe_driven_materializing_window_converges() {
        // PUSH fixture: world_a = supplier (unheld at first), world_b = demander.
        let (mut server, world_a, world_b, _sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(3);

        let sub_handle = ClientHandle(2);
        let mut sub = NetworkedClient::new();
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut sub_stats = WireStats::default();

        // Join: DEMANDER world (world_b) only — the carrier feeds world_b's
        // demand-gen from the unheld world_a supplier.
        {
            let outs = register_client(&mut server, sub_handle, &[world_b]);
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: sub_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
        }
        assert_eq!(
            sub.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );

        let mut saw_dispatch = false;
        let mut subscribed = false;
        let mut subscribe_tick = Ticks::MAX;
        let mut carrier_present_at_subscribe = false;

        for i in 0..150 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let tick = server.current_tick();

            // Carrier shipped to sub THIS tick (inspect before delivering).
            let carrier_len = carrier_updates_to(&outs, sub_handle);

            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }
            // The subscribe itself legitimately triggers a resync request, so
            // only police drift on the steady-state ticks.
            if !subscribed {
                assert_no_resync_request(&sub_outputs, "sub", tick);
            }

            // Subscribe to the SUPPLIER world (world_a) MID-STREAM, the moment
            // capacity is actively flowing to the demander-only client (a flight
            // dispatched AND the carrier is non-empty this tick) — so the
            // materializing window genuinely overlaps live capacity.
            if !subscribed && saw_dispatch && carrier_len > 0 && i >= 30 {
                carrier_present_at_subscribe = true;
                // Step 1: subscribe → the client acks and auto-emits a
                // subscribe-driven RequestResync.
                let outs = server.process(ServerInput::ClientSubscribeWorld {
                    client: sub_handle,
                    request: factory_protocol::SubscribeWorld {
                        request_id: factory_types::ClientRequestId(7),
                        world_id: world_a,
                    },
                });
                let collected = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
                // Step 2: forward the client's auto-emitted resync (subscribe-
                // driven: world_subset = Some([world_a])).
                let (rt, lc, ws) = collected
                    .iter()
                    .find_map(|o| match o {
                        ClientOutput::RequestResync {
                            at_tick,
                            local_checksum,
                            world_subset,
                        } => Some((*at_tick, *local_checksum, world_subset.clone())),
                        _ => None,
                    })
                    .expect("fresh subscribe must auto-emit a RequestResync");
                let resync_outs = server.process(ServerInput::ClientRequestResync {
                    client: sub_handle,
                    at_tick: rt,
                    local_checksum: lc,
                    world_subset: ws,
                });
                deliver(&mut sub, sub_handle, &resync_outs, &mut sub_stats);
                subscribed = true;
                subscribe_tick = tick;
            }

            // (a) The held demander world NEVER diverges across the handoff.
            assert_eq!(
                sub.universe().world_state_hash(world_b),
                server.universe().world_state_hash(world_b),
                "held demander world-B diverged at tick {tick} (GH #180 #8)"
            );

            if subscribed {
                // (b) The newly-subscribed supplier world lands verbatim and
                // stays converged.
                assert_eq!(
                    sub.universe().world_state_hash(world_a),
                    server.universe().world_state_hash(world_a),
                    "newly-subscribed supplier world-A diverged at tick {tick} (GH #180 #8)"
                );
                // (c) Once world_a is materialized (a couple ticks past the
                // subscribe), the client holds both worlds and its carrier goes
                // empty — world_a is regenerated locally, shipping any update
                // would double-count.
                if tick >= subscribe_tick.saturating_add(3) {
                    assert_eq!(
                        carrier_len, 0,
                        "carrier still shipping {carrier_len} updates to a fully-materialized \
                         client at tick {tick} (world-A should regenerate locally) (GH #180 #8)"
                    );
                }
            }
        }

        assert!(saw_dispatch, "no PUSH flight ever dispatched — run vacuous");
        assert!(subscribed, "never subscribed mid-stream — run vacuous");
        assert!(
            carrier_present_at_subscribe,
            "carrier was empty when the mid-stream subscribe fired — the window never overlapped \
             live capacity (the exact gap #8 closes)",
        );
        assert!(
            sub_stats.flights >= 1,
            "subscriber received no FlightInfo (saw {}) — carrier path not exercised",
            sub_stats.flights,
        );
    }

    /// A DEMANDER-only subscriber stays converged when
    /// the UNHELD supplier is REMOVED mid-flight.
    ///
    /// PUSH fixture, so the supplier (world_a, unheld) is the flight OWNER;
    /// removing it mid-Outbound yields an `OwnerKilledOutbound` disposition.
    /// (By the flight geometry the PUSH supplier is the owner — its removal is
    /// `OwnerKilledOutbound`; `Converted` is the non-owner case. The invariant
    /// is the same either way: the unheld supplier's release must reach the held
    /// demander.)
    ///
    /// The held demander (world_b) must (a) replay the owner-absent flight
    /// cleanup that routes to it and (b) drop the removed supplier
    /// from its carrier-fed sub-cache so its demand-gen stops reserving against
    /// a gone supplier. (b) is the eviction-carrier path: a demander-only client never
    /// applies the structural removal (world_a is unheld), so its own
    /// `consume_structural` eviction never fires; the supplier instead rides the
    /// `SpatialTick.evicted_suppliers` channel and the client runs the SAME
    /// `drop_supplier_entries` the server's removal path runs. Without the fix
    /// the phantom supplier strands and world_b diverges ~10 ticks later.
    #[test]
    fn pipeline_wire_lockstep_unheld_supplier_release_converges() {
        // PUSH fixture: world_a = supplier (= owner, UNHELD), world_b = demander.
        let (mut server, world_a, world_b, sup_seg, _dem_seg, _drone_net) =
            build_two_world_drone_server(3);

        let sub_handle = ClientHandle(2);
        let mut sub = NetworkedClient::new();
        sub.set_client_id(factory_protocol::ClientId(sub_handle.0));
        let mut sub_stats = WireStats::default();

        // Join: DEMANDER world (world_b) only; the unheld world_a supplier feeds
        // its demand-gen over the carrier.
        {
            let outs = register_client(&mut server, sub_handle, &[world_b]);
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let outs = server.process(ServerInput::ClientRequestResync {
                client: sub_handle,
                at_tick: server.current_tick(),
                local_checksum: None,
                world_subset: None,
            });
            deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
        }
        assert_eq!(
            sub.universe().world_state_hash(world_b),
            server.universe().world_state_hash(world_b),
        );

        let mut saw_dispatch = false;
        let mut released = false;
        let mut release_tick = Ticks::MAX;
        let mut saw_disposition = false;

        for i in 0..150 {
            let current = server.current_tick();
            let _ = server.process(ServerInput::ClientTickAck {
                client: sub_handle,
                tick: current,
            });
            let outs = server.force_tick();
            let tick = server.current_tick();
            let carrier_len = carrier_updates_to(&outs, sub_handle);

            // After release, watch for the flight-cleanup disposition routed to
            // the held demander (the owner-absent path).
            if released {
                for o in &outs {
                    if let ServerOutput::SendAddonTick {
                        client,
                        tag,
                        payload,
                    } = o
                        && *client == sub_handle
                        && *tag == factory_drone::SPATIAL_ADDON_TAG
                    {
                        let spatial =
                            factory_addon_types::decode_addon_frame::<SpatialTick>(payload)
                                .unwrap();
                        for e in &spatial.drone_outputs.demand_expirations {
                            if matches!(
                                e.disposition,
                                factory_drone::FlightDisposition::OwnerKilledOutbound
                            ) {
                                saw_disposition = true;
                            }
                        }
                    }
                }
            }

            let sub_outputs = deliver(&mut sub, sub_handle, &outs, &mut sub_stats);
            if server.spatial().active_flights().count() > 0 {
                saw_dispatch = true;
            }
            assert_no_resync_request(&sub_outputs, "sub", tick);

            // Release the UNHELD supplier (owner) station mid-flight, via a
            // server-origin mutation on world_a (which the subscriber does not
            // hold) — the disposition + the eviction must still reach it over
            // the SpatialTick.
            if !released && saw_dispatch && server.spatial().active_flights().count() > 0 && i >= 20
            {
                let (_h, sched_outs) = server
                    .schedule_server_mutation(
                        world_a,
                        sup_seg,
                        vec![SegmentOp::RemoveSlotBank {
                            bank: SlotBankIdRef::existing(
                                SlotBankId::new(0),
                                SlotBankGeneration::ZERO,
                            ),
                            cascade: true,
                        }],
                        1,
                    )
                    .expect("schedule supplier removal");
                deliver(&mut sub, sub_handle, &sched_outs, &mut sub_stats);
                released = true;
                release_tick = tick;
            }

            // Teeth: the held demander converges through AND after the unheld
            // supplier's removal (the eviction-carrier fix).
            assert_eq!(
                sub.universe().world_state_hash(world_b),
                server.universe().world_state_hash(world_b),
                "held demander world-B diverged at tick {tick} after the unheld supplier's \
                 removal (GH #180 #7)"
            );

            // Once the removal has fully applied and any in-flight trip has
            // drained, the carrier must carry NO supplier capacity (the supplier
            // is gone).
            if released && tick >= release_tick.saturating_add(8) {
                assert_eq!(
                    carrier_len, 0,
                    "carrier still shipping {carrier_len} supplier updates at tick {tick} after \
                     the supplier was removed (GH #180 #7)"
                );
            }
        }

        assert!(saw_dispatch, "no PUSH flight ever dispatched — run vacuous");
        assert!(released, "supplier was never released — run vacuous");
        assert!(
            saw_disposition,
            "the unheld supplier's removal routed no OwnerKilledOutbound disposition to the held \
             demander — the owner-absent cleanup path (#164 M2) was not exercised",
        );
        assert!(
            sub_stats.flights >= 1,
            "demander-only subscriber received no FlightInfo (saw {}) — carrier path not exercised",
            sub_stats.flights,
        );
    }
}

// =============================================================================
// Multi-world state-hash continuity
// =============================================================================
//
// Verifies that a partial-subscription client whose
// local `Universe` contains only its subscribed worlds keeps each
// world's `state_hash` in lockstep with the server's, even while
// mutation traffic flows across non-subscribed worlds.

#[cfg(test)]
mod multi_world_state_hash_tests {
    use super::*;
    use factory_core::CHECKSUM_INTERVAL_TICKS;
    use factory_core::logistics::StackSizeConfig;
    use factory_core::production::FactoryStatus;
    use factory_protocol::SubscribeWorld;
    use factory_protocol::mutation::{SegmentOp, UniverseOp};
    use factory_spatial::WorldCoords;
    use factory_types::{ClientRequestId, FactoryId, FactoryRef, ResearchTypeId};

    /// Build a 3-world universe with one storage segment in each
    /// world. Returns `(universe, worlds, segments)` aligned by index.
    fn build_three_world_universe() -> (Universe, [WorldId; 3], [SegmentId; 3]) {
        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let mut worlds = [WorldId(0); 3];
        let mut segments = [SegmentId::new(0, 0); 3];
        for (i, w) in worlds.iter_mut().enumerate() {
            *w = universe.add_world(WorldCoords::new(i as i32, 0, 0));
            let seg = SegmentBuilder::new()
                .storage(100, cfg)
                .build_for_world(&universe, *w);
            segments[i] = universe.add_segment(*w, seg).unwrap();
        }
        (universe, worlds, segments)
    }

    /// Dispatch one server-output payload to the client, applying the
    /// subset of arms relevant to per-world subscription + universe
    /// mutation lifecycle. Other variants are ignored; this is not a
    /// full transport translator, just enough for state-hash continuity
    /// assertions to fire.
    fn dispatch(client: &mut NetworkedClient, handle: ClientHandle, outs: &[ServerOutput]) {
        for out in outs {
            match out {
                ServerOutput::SendWelcome {
                    client: c,
                    assigned_worlds,
                    initial_tick,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWelcome {
                        assigned_worlds: assigned_worlds.clone(),
                        initial_tick: *initial_tick,
                    });
                }
                ServerOutput::SendWorldSubscribed { client: c, ack } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
                }
                ServerOutput::SendTick {
                    client: c,
                    tick,
                    segment_mutations_applied,
                    world_mutations_applied,
                    world_checksums,
                    ..
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveTick {
                        tick: *tick,
                        segment_mutations_applied: segment_mutations_applied.clone(),
                        world_mutations_applied: world_mutations_applied.clone(),
                        world_checksums: world_checksums.clone(),
                    });
                }
                // Paired addon (drone/spatial)
                // sibling — deliver it so per-world state-hash
                // continuity (which folds in drone state) still holds.
                // Generic envelope: move the opaque bytes through, no
                // decode/re-encode.
                ServerOutput::SendAddonTick {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonTick {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::BroadcastSegmentMutationScheduled {
                    recipients,
                    scheduled,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveSegmentMutationScheduled(
                        scheduled.clone(),
                    ));
                }
                ServerOutput::BroadcastUniverseMutationScheduled {
                    recipients,
                    scheduled,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveUniverseMutationScheduled(
                        scheduled.clone(),
                    ));
                }
                ServerOutput::BroadcastAppliedUniverseMutation {
                    recipients,
                    applied,
                } if recipients.contains(&handle) => {
                    let _ = client
                        .process(ClientInput::ReceiveUniverseMutationApplied(applied.clone()));
                }
                ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveUniverseContext {
                        context: context.clone(),
                    });
                }
                ServerOutput::SendAddonUniverseCtx {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonUniverseContext {
                        tag: *tag,
                        // Server side boxes the payload; ClientInput's is
                        // unboxed — unbox the move.
                        payload: (**payload).clone(),
                    });
                }
                ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSnapshot {
                        bundle: bundle.clone(),
                    });
                }
                ServerOutput::SendAddonWorldSnapshot {
                    client: c,
                    tag,
                    world,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonWorldSnapshot {
                        tag: *tag,
                        world: *world,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::ResyncComplete {
                    client: c,
                    at_tick,
                    worlds,
                    assigned_worlds,
                    kind,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveResyncComplete {
                        at_tick: *at_tick,
                        worlds: worlds.clone(),
                        assigned_worlds: assigned_worlds.clone(),
                        kind: *kind,
                    });
                }
                _ => {}
            }
        }
    }

    /// A client subscribed to only world A keeps its
    /// per-world `state_hash` in lockstep with the server's for A,
    /// while mutation traffic + universe-tier ops fire across all
    /// three worlds. Sibling of `partial_subscriber_state_hash_matches_on_subscribed_world`
    /// (steady-state) — this variant adds mutation traffic to
    /// validate the invariant under realistic load.
    ///
    /// Asserts hash continuity at every `CHECKSUM_INTERVAL_TICKS`
    /// boundary and that the client's universe never contains any
    /// world besides A. Doubles as the harness scaffold that the
    /// deferred drone-subsystem regression tests can build on.
    #[test]
    fn partial_subscription_keeps_per_world_state_hash_in_lockstep_under_traffic() {
        let (universe, worlds, segments) = build_three_world_universe();
        let cfg = SlotLimitConfigId(0);
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        // Server-side: client is subscribed to A only — server's
        // broadcast filter will skip B and C's outputs for this client.
        let connect_outputs = register_client(&mut server, client_handle, &[worlds[0]]);

        // Drive the boot handshake through a real NetworkedClient using
        // the dispatcher helper. After connect, run a synthetic resync
        // to populate world A via SendWorldSnapshot.
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![worlds[0]]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // Client mirrors *every* world's metadata (UniverseContext is
        // shipped once at welcome — subscribe-driven resync doesn't
        // re-ship). Unsubscribed worlds are skeletal (coords only;
        // no segments, no power). Only the subscribed world has full
        // data, so its hash matches the server's.
        assert_eq!(client.universe().world_count(), 3);
        assert!(client.universe().world(worlds[0]).is_some());
        assert!(client.universe().world(worlds[1]).is_some());
        assert!(client.universe().world(worlds[2]).is_some());
        assert_eq!(
            client.universe().world_state_hash(worlds[0]),
            server.universe().world_state_hash(worlds[0]),
            "starting world-A hashes must match before any mutation traffic",
        );
        // Skeletal worlds B/C must NOT match the server's authoritative
        // hashes — the client has no segments / power for them.
        assert_ne!(
            client.universe().world_state_hash(worlds[1]),
            server.universe().world_state_hash(worlds[1]),
            "world B should be skeletal on the client (no segments)",
        );
        assert_ne!(
            client.universe().world_state_hash(worlds[2]),
            server.universe().world_state_hash(worlds[2]),
            "world C should be skeletal on the client (no segments)",
        );

        // Mutation traffic: every few ticks, schedule an `AddStorage`
        // op on each world's segment. The server's broadcast filter
        // ensures the client only sees A's broadcasts; B/C ops flow
        // through but the client is oblivious. Sprinkle in a
        // universe-tier `SetResearchCap` for the universe-mutation
        // lifecycle cross-check.
        let mut next_research_cap_value: u64 = 100;
        for tick_iter in 0..(CHECKSUM_INTERVAL_TICKS * 3 + 5) {
            if tick_iter % 4 == 0 {
                for i in 0..3 {
                    let (_handle, sched_outs) = server
                        .schedule_server_mutation(
                            worlds[i],
                            segments[i],
                            vec![SegmentOp::AddStorage {
                                spec: StorageSpec::new(50 + tick_iter, cfg),
                            }],
                            1,
                        )
                        .expect("schedule");
                    // Dispatch the scheduled-broadcast so the client
                    // queues world-A's mutation for apply at apply_at_tick.
                    dispatch(&mut client, client_handle, &sched_outs);
                }
            }
            if tick_iter % 8 == 0 {
                let (_handle, univ_outs) = server
                    .schedule_server_universe_mutation(
                        UniverseOp::SetResearchCap {
                            rt: ResearchTypeId(0),
                            cap: Some(next_research_cap_value),
                        },
                        1,
                    )
                    .expect("schedule");
                dispatch(&mut client, client_handle, &univ_outs);
                next_research_cap_value += 100;
            }

            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            // ReceiveTick already advances the client's universe — no
            // explicit tick_sim call needed (would double-tick).

            let current_tick = server.current_tick();
            if current_tick > 0 && current_tick.is_multiple_of(CHECKSUM_INTERVAL_TICKS) {
                let server_hash_a = server.universe().world_state_hash(worlds[0]);
                let client_hash_a = client.universe().world_state_hash(worlds[0]);
                assert_eq!(
                    client_hash_a, server_hash_a,
                    "tick {tick_iter}: world-A hashes diverged \
                     (client={client_hash_a:?} server={server_hash_a:?})",
                );
            }
        }

        // Final invariant: client universe still mirrors all three
        // world metadata entries (welcome-time UniverseContext is the
        // single authoritative source). Worlds B/C remain skeletal —
        // their hashes are NOT in lockstep with the server's (the
        // client has no segments/power for them). Only world A's
        // hash matches.
        assert_eq!(client.universe().world_count(), 3);
        for w in [worlds[1], worlds[2]] {
            assert!(
                client.universe().world(w).is_some(),
                "metadata for {w:?} survives via UniverseContext",
            );
            assert_ne!(
                client.universe().world_state_hash(w),
                server.universe().world_state_hash(w),
                "unsubscribed {w:?} stays skeletal — must not match server's hash",
            );
        }
        assert_eq!(
            client.universe().world_state_hash(worlds[0]),
            server.universe().world_state_hash(worlds[0]),
            "post-traffic world-A hashes must match",
        );
    }

    /// Research-bitmap cross-world: a research-blocked flip **driven by
    /// production in an UNSUBSCRIBED world** rides the universe-tier
    /// `UniverseOp::UpdateResearchBlocked` lifecycle to a partial-subscription
    /// client in lockstep.
    ///
    /// The server's `execute_tick_impl` detection (server-only,
    /// `!is_client_mirror`) computes `proposed_research_blocked_bitmap()` from
    /// caps + the (production-fed) accumulator; when it diverges it schedules
    /// `UpdateResearchBlocked`, which broadcasts to EVERY connected client
    /// (universe ops are not world-scoped). The client **trusts** the wire
    /// bitmap (no revalidation — a partial subscriber lacks the full
    /// accumulator). This is the first integration coverage of that wire
    /// lifecycle: the existing multi-world traffic test only issues a *manual*
    /// `SetResearchCap` on storage-only segments (accumulator stays 0, so the
    /// bitmap never flips), and the core research tests flip it via the
    /// single-player `sync_research_blocked_bitmap` helper, not the wire.
    #[test]
    fn research_bitmap_flip_from_unsubscribed_world_propagates_to_partial_subscriber() {
        use factory_core::utils::builders::FactoryBuilder;
        const RESEARCH_RED: ResearchTypeId = ResearchTypeId(0);
        const ITEM_A: factory_types::ItemType = 1;
        const CYCLE_TICKS: u16 = 5;
        const WATTS: u64 = 100;

        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        // World A — a plain storage segment; the client subscribes HERE.
        let world_a = universe.add_world(WorldCoords::new(0, 0, 0));
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let _seg_a = universe.add_segment(world_a, seg_a).unwrap();

        // World B — a research-producing source factory (powered). The client
        // is NOT subscribed here; world_B's production drives the universe-tier
        // research-blocked flip the partial subscriber must still observe.
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let power_node = factory_types::PowerNodeRef::new(
            world_b,
            universe.world_mut(world_b).unwrap().add_power_node(),
        );
        let _net = universe.network_for_node(power_node).unwrap();
        let generator = universe
            .world_mut(world_b)
            .unwrap()
            .add_passive_generator(WATTS as u32);
        universe
            .world_mut(world_b)
            .unwrap()
            .attach_passive_generator(generator, power_node)
            .unwrap();
        let seg_b = SegmentBuilder::new()
            .factory(
                FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS)
                    .with_power_consumer(power_node, WATTS)
                    .with_research(RESEARCH_RED, 10),
            )
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world_b);
        let _seg_b = universe.add_segment(world_b, seg_b).unwrap();

        // Low cap (2 cycles' worth at 10 pts/cycle) so production trips it
        // quickly, flipping the RESEARCH_RED bit.
        universe.set_research_cap(RESEARCH_RED, 20);

        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let mut client = NetworkedClient::new();

        // Subscribe to world_A ONLY, then resync to populate it.
        let connect_outputs = register_client(&mut server, client_handle, &[world_a]);
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // Both start unblocked.
        assert!(
            !server.universe().research_blocked_bitmap().any(),
            "server should start with nothing research-blocked",
        );
        assert!(
            !client.universe().research_blocked_bitmap().any(),
            "client should start with nothing research-blocked",
        );

        // Drive ticks: world_B's factory accumulates research; at the cap the
        // server detects the divergence and emits UpdateResearchBlocked, which
        // broadcasts to the partial subscriber (universe-tier) and applies
        // ~min_apply_latency ticks later on both peers.
        for _ in 0..60 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
        }

        // Non-vacuity: production actually tripped the cap on the server,
        // flipping the RESEARCH_RED bit (this is what makes the convergence
        // assert meaningful — a never-flipped bitmap would be trivially equal).
        let server_bitmap = server.universe().research_blocked_bitmap();
        assert!(
            server_bitmap.any(),
            "server research-blocked bitmap never flipped — world_B's production \
             never hit the cap (tune cap / tick count)",
        );
        assert!(
            server_bitmap.get(RESEARCH_RED.0 as usize),
            "expected the RESEARCH_RED bit set on the server",
        );

        // Propagation: the partial subscriber (world_A only) tracks the
        // universe-tier flip driven entirely by world_B — a world it never
        // subscribed to and has no segments for.
        assert_eq!(
            client.universe().research_blocked_bitmap(),
            server.universe().research_blocked_bitmap(),
            "partial subscriber's research-blocked bitmap did not converge with the \
             server's after a production-driven flip in an unsubscribed world",
        );

        // world_A stays in lockstep through the universe-op traffic.
        assert_eq!(
            client.universe().world_state_hash(world_a),
            server.universe().world_state_hash(world_a),
            "subscribed world_A hash diverged across the research-bitmap propagation",
        );
    }

    // =========================================================================
    // universe config-registry wire ops end-to-end.
    //
    // The three `UniverseOp` config variants (`AddSlotLimitConfig`,
    // `SetSlotLimitConfig`, `SetStackSizeConfig`) ride the same server-origin
    // universe-mutation lifecycle these tests already exercise for
    // `SetResearchCap` / `UpdateResearchBlocked`. These cover the three things
    // the unit + server-lockstep tests do not: (a) config ops interleaved with
    // real multi-world segment traffic keep every subscribed world's
    // `state_hash` in lockstep while the client's registry / stack-size config
    // read back the new values; (b) a late-joiner receives an in-flight config
    // op via the connect-time replay and applies it at the same tick; (c) the
    // D3 wake sweep is non-vacuously load-bearing — a raise re-engages a
    // producer that had parked asleep on a full slot-limited output.
    // =========================================================================

    /// (a) Config ops interleaved with multi-world segment traffic: every
    /// subscribed world's `state_hash` stays in lockstep, and the partial
    /// subscriber's registry + stack-size config read back every replicated
    /// value. Adds mint deterministic ids on both peers (D4), a `Set` raises an
    /// existing config (D2), and `SetStackSizeConfig` replaces the global size —
    /// all while `AddStorage` traffic churns across all three worlds.
    #[test]
    fn universe_config_ops_replicate_under_multi_world_traffic() {
        let (mut universe, worlds, segments) = build_three_world_universe();
        // A boot-time small-limit config whose id is known before the server
        // starts, so a mid-session `SetSlotLimitConfig` can raise it (a config
        // minted mid-session by `Add` is only readable after its apply tick).
        let raisable = universe.add_slot_limit_config(SlotLimitConfig::new(4));
        // AddStorage traffic reuses the seeded unlimited config at id 0.
        let cfg = SlotLimitConfigId(0);

        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[worlds[0]]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![worlds[0]]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        let initial_len = server.universe().slot_limit_registry().len();
        let mut num_adds: u16 = 0;
        let mut num_stacks: u16 = 0;
        let mut raised = false;
        let loop_len = CHECKSUM_INTERVAL_TICKS * 3 + 5;
        for tick_iter in 0..loop_len {
            // Segment traffic across all three worlds (mirrors the sibling
            // multi-world hash test — the client only sees world A's arm).
            if tick_iter % 4 == 0 {
                for i in 0..3 {
                    let (_h, sched_outs) = server
                        .schedule_server_mutation(
                            worlds[i],
                            segments[i],
                            vec![SegmentOp::AddStorage {
                                spec: StorageSpec::new(50 + tick_iter, cfg),
                            }],
                            1,
                        )
                        .expect("schedule segment op");
                    dispatch(&mut client, client_handle, &sched_outs);
                }
            }
            // Universe config-op traffic — gated to the first portion so every
            // op has applied on both peers before the assertions run.
            if tick_iter < loop_len - 10 {
                if tick_iter.is_multiple_of(10) {
                    let (_h, outs) = server
                        .schedule_server_universe_mutation(
                            UniverseOp::AddSlotLimitConfig {
                                config: SlotLimitConfig::new(10 + num_adds),
                            },
                            1,
                        )
                        .expect("schedule add");
                    dispatch(&mut client, client_handle, &outs);
                    num_adds += 1;
                }
                if tick_iter.is_multiple_of(14) {
                    num_stacks += 1;
                    let (_h, outs) = server
                        .schedule_server_universe_mutation(
                            UniverseOp::SetStackSizeConfig {
                                config: StackSizeConfig::new(4 + num_stacks),
                            },
                            1,
                        )
                        .expect("schedule stack-size");
                    dispatch(&mut client, client_handle, &outs);
                }
                if tick_iter == 20 && !raised {
                    let (_h, outs) = server
                        .schedule_server_universe_mutation(
                            UniverseOp::SetSlotLimitConfig {
                                id: raisable,
                                config: SlotLimitConfig::new(16),
                            },
                            1,
                        )
                        .expect("schedule raise");
                    dispatch(&mut client, client_handle, &outs);
                    raised = true;
                }
            }

            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);

            let current_tick = server.current_tick();
            if current_tick > 0 && current_tick.is_multiple_of(CHECKSUM_INTERVAL_TICKS) {
                assert_eq!(
                    client.universe().world_state_hash(worlds[0]),
                    server.universe().world_state_hash(worlds[0]),
                    "tick {tick_iter}: world-A hash diverged under config-op traffic",
                );
            }
        }
        // Drain: flush any still-pending config op so the final reads are
        // deterministic on both peers.
        for _ in 0..6 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
        }

        // Non-vacuity: the traffic was actually meaningful.
        assert!(
            num_adds >= 3 && num_stacks >= 2 && raised,
            "config-op traffic too sparse to be meaningful (adds={num_adds}, stacks={num_stacks}, raised={raised})",
        );

        // Every `AddSlotLimitConfig` minted the same id on both peers (D4).
        let server_len = server.universe().slot_limit_registry().len();
        assert_eq!(
            server_len,
            initial_len + num_adds as usize,
            "server registry grew by exactly the number of adds",
        );
        assert_eq!(
            client.universe().slot_limit_registry().len(),
            server_len,
            "client registry did not converge with the server's",
        );
        // Every config (seeded, added, raised) reads back identically.
        for idx in 0..server_len {
            let id = SlotLimitConfigId(idx as u32);
            assert_eq!(
                client
                    .universe()
                    .slot_limit_config(id)
                    .map(|c| c.default_limit()),
                server
                    .universe()
                    .slot_limit_config(id)
                    .map(|c| c.default_limit()),
                "slot-limit config {idx} diverged between client and server",
            );
        }
        // The minted adds carry their scheduled per-op defaults.
        for j in 0..num_adds {
            let id = SlotLimitConfigId((initial_len + j as usize) as u32);
            assert_eq!(
                server
                    .universe()
                    .slot_limit_config(id)
                    .expect("minted config present")
                    .default_limit(),
                10 + j,
                "minted add {j} default",
            );
        }
        // The raise landed on both peers.
        assert_eq!(
            server
                .universe()
                .slot_limit_config(raisable)
                .unwrap()
                .default_limit(),
            16,
        );
        assert_eq!(
            client
                .universe()
                .slot_limit_config(raisable)
                .unwrap()
                .default_limit(),
            16,
            "SetSlotLimitConfig raise did not replicate to the client",
        );
        // Stack-size config replicated to the last scheduled value.
        assert_eq!(
            server.universe().stack_size_config().default_size(),
            4 + num_stacks,
        );
        assert_eq!(
            client.universe().stack_size_config().default_size(),
            server.universe().stack_size_config().default_size(),
            "SetStackSizeConfig did not replicate to the client",
        );
    }

    /// (b) A late-joiner connecting while a config op is still pending receives
    /// it through the connect-time in-flight replay and applies it at the same
    /// tick as the server — its registry converges without ever having seen the
    /// original schedule broadcast.
    #[test]
    fn late_joiner_applies_in_flight_config_op_via_replay() {
        let mut universe = Universe::new();
        let world = universe.add_world(WorldCoords::new(0, 0, 0));
        let seg = SegmentBuilder::new()
            .storage(100, SlotLimitConfigId(0))
            .build_for_world(&universe, world);
        let _seg_id = universe.add_segment(world, seg).unwrap();

        let mut server = DedicatedServer::new(universe);
        let server_len_before = server.universe().slot_limit_registry().len();

        // Schedule an add BEFORE any client connects, with a delay large enough
        // to still be pending after the connect + resync handshake.
        let (_h, _sched) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddSlotLimitConfig {
                    config: SlotLimitConfig::new(7),
                },
                4,
            )
            .expect("schedule add");

        // Connect the late-joiner. The connect stream must carry the pending op
        // addressed to just this client (the in-flight replay).
        let client_handle = ClientHandle(1);
        let mut client = NetworkedClient::new();
        let connect_outputs = register_client(&mut server, client_handle, &[world]);
        assert!(
            connect_outputs.iter().any(|o| matches!(
                o,
                ServerOutput::BroadcastUniverseMutationScheduled { recipients, .. }
                    if recipients.contains(&client_handle)
            )),
            "connect must replay the in-flight universe op to the late-joiner",
        );
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // Still pending — neither peer has grown the registry yet.
        assert_eq!(
            client.universe().slot_limit_registry().len(),
            server_len_before,
            "op must not have applied yet on the client",
        );
        assert_eq!(
            server.universe().slot_limit_registry().len(),
            server_len_before,
            "op must not have applied yet on the server",
        );

        // Drive ticks past the apply tick. The op applies at the same tick on
        // both peers; the world hash never diverges across it.
        for _ in 0..8 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            assert_eq!(
                client.universe().world_state_hash(world),
                server.universe().world_state_hash(world),
                "world hash diverged across the in-flight config-op apply",
            );
        }

        // The late-joiner applied the replayed op: registry converged and the
        // new config reads back identically.
        let server_len_after = server.universe().slot_limit_registry().len();
        assert_eq!(
            server_len_after,
            server_len_before + 1,
            "server applied the pending add",
        );
        assert_eq!(
            client.universe().slot_limit_registry().len(),
            server_len_after,
            "late-joiner's registry converged with the server's",
        );
        let new_id = SlotLimitConfigId((server_len_after - 1) as u32);
        assert_eq!(
            client
                .universe()
                .slot_limit_config(new_id)
                .map(|c| c.default_limit()),
            Some(7),
            "the replayed config did not read back on the late-joiner",
        );
    }

    /// (c) Non-vacuous wake regression: a source factory feeding a
    /// slot-limited storage parks asleep once the storage saturates
    /// (`FactoryStatus::OutputsFull`). Raising the slot-limit config lifts the
    /// ceiling but touches no entity, so nothing wakes the producer *except*
    /// the D3 sweep in the `SetSlotLimitConfig` apply arm. The load-bearing
    /// assertion is that the storage's item count grows past its old saturation
    /// point after the raise; neuter `wake_slot_limit_config_consumers`
    /// (make it a no-op) and the producer stays parked, the count stays flat,
    /// and this test fails — verified by hand during authoring.
    #[test]
    fn slot_limit_raise_wakes_stalled_producer_in_lockstep() {
        const ITEM_A: factory_types::ItemType = 1;
        const SLOTS: u32 = 2;
        const OLD_LIMIT: u16 = 3;
        const NEW_LIMIT: u16 = 24;

        let mut universe = Universe::new();
        // One small-limit config cited by BOTH the source's output buffer and
        // the storage, so the raise widens both and the D3 sweep sees the
        // segment as a citing consumer.
        let small = universe.add_slot_limit_config(SlotLimitConfig::new(OLD_LIMIT));
        let world = universe.add_world(WorldCoords::new(0, 0, 0));
        let seg = SegmentBuilder::new()
            .factory(FactoryBuilder::source(ITEM_A, 1, 1).with_slot_limit_config(small))
            .storage(SLOTS, small)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, seg).unwrap();
        let storage_ref = StorageRef::new(seg_id, StorageId::new(0));
        let factory_ref = FactoryRef::new(seg_id, FactoryId::new(0));

        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // Saturate: run until the storage is full at SLOTS*OLD_LIMIT and the
        // source reports OutputsFull (its output buffer topped off, now parked).
        let saturated = SLOTS * OLD_LIMIT as u32;
        let mut stalled = false;
        for _ in 0..200 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            if server.universe().storage_item_count(storage_ref) == Some(saturated)
                && server.universe().factory_status(factory_ref) == Some(FactoryStatus::OutputsFull)
            {
                stalled = true;
                break;
            }
        }
        assert!(stalled, "producer never parked on the slot-limited storage");

        // Confirm the park is genuine: no progress across idle ticks.
        let before = server.universe().storage_item_count(storage_ref);
        assert_eq!(before, Some(saturated));
        for _ in 0..10 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
        }
        assert_eq!(
            server.universe().storage_item_count(storage_ref),
            before,
            "parked producer made progress before the raise — stall is not real",
        );
        assert_eq!(
            client.universe().world_state_hash(world),
            server.universe().world_state_hash(world),
            "world hash diverged before the raise",
        );

        // Raise the slot-limit config via the wire op. Its apply fires the D3
        // wake sweep on BOTH peers.
        let (_h, sched) = server
            .schedule_server_universe_mutation(
                UniverseOp::SetSlotLimitConfig {
                    id: small,
                    config: SlotLimitConfig::new(NEW_LIMIT),
                },
                1,
            )
            .expect("raise schedules");
        dispatch(&mut client, client_handle, &sched);

        // Within a bounded window the producer resumes and the storage grows
        // past its old saturation point — the wake is what makes this happen.
        let mut resumed = false;
        for _ in 0..40 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            assert_eq!(
                client.universe().world_state_hash(world),
                server.universe().world_state_hash(world),
                "world hash diverged across the wake",
            );
            if server
                .universe()
                .storage_item_count(storage_ref)
                .unwrap_or(0)
                > saturated
            {
                resumed = true;
                break;
            }
        }
        assert!(
            resumed,
            "raising the slot limit did not wake the parked producer — the D3 \
             wake sweep is load-bearing (neuter it and this assert fails)",
        );

        // The client mirrored the same resumed production in lockstep.
        assert_eq!(
            client.universe().storage_item_count(storage_ref),
            server.universe().storage_item_count(storage_ref),
            "client did not mirror the resumed production",
        );
    }

    // =========================================================================
    // world/segment lifecycle wire ops end-to-end.
    //
    // `UniverseOp::{AddWorld, AddWorldSegment}` ride the same server-origin
    // universe-mutation lifecycle the config ops (above) and `RemoveWorld`
    // already exercise. These integration tests cover what the unit +
    // server-lockstep tests do not: the ops interleaved with real multi-world
    // segment traffic + mid-session subscription to a freshly-minted world (a);
    // in-flight replay to a late-joiner (b); uniform apply on an unsubscribed
    // mirror + REPLACE re-install (c); `WorldId` reuse / latest-binding (D6,
    // d/d′); the uniformity-under-partial-subscription rule (D3, e);
    // and the two full-resync straddle regressions (D9 ghost drop + D10
    // retained-queue clear, f).
    // =========================================================================

    /// Advance `n` server ticks, acking + dispatching each to the client, so a
    /// scheduled op reaches its (floor-clamped) apply tick with the client
    /// tracking the server.
    fn drive_ticks_dispatch(
        server: &mut DedicatedServer,
        client: &mut NetworkedClient,
        handle: ClientHandle,
        n: usize,
    ) {
        for _ in 0..n {
            server.process(ServerInput::ClientTickAck {
                client: handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(client, handle, &outs);
        }
    }

    /// Drive just past the `min_apply_latency` floor so the last-scheduled op
    /// has applied on both peers.
    fn drive_to_apply(
        server: &mut DedicatedServer,
        client: &mut NetworkedClient,
        handle: ClientHandle,
    ) {
        drive_ticks_dispatch(
            server,
            client,
            handle,
            factory_server::DEFAULT_MIN_APPLY_LATENCY as usize + 2,
        );
    }

    /// Drive the real client into a **full** resync (`awaiting_resync = true`)
    /// via the documented checksum-mismatch trigger: feed a `ReceiveTick`
    /// carrying a deliberately-wrong `world_checksums` entry for a subscribed
    /// world. Asserts the client emitted a full `RequestResync`. Used by the
    /// straddle regressions to open the AwaitingResync window without poking the
    /// client's `pub(crate)` internals (integration tests see the public API
    /// only). `world_a` is storage-only, so an empty tick doesn't change its
    /// hash — the XOR guarantees a mismatch.
    fn force_full_resync(client: &mut NetworkedClient, subscribed_world: WorldId) {
        let real = client
            .universe()
            .world_state_hash(subscribed_world)
            .expect("subscribed world has a local hash");
        let next_tick = client.universe().current_tick() + 1;
        let outs = client.process(ClientInput::ReceiveTick {
            tick: next_tick,
            segment_mutations_applied: Arc::from(Vec::new()),
            world_mutations_applied: Arc::from(Vec::new()),
            world_checksums: Arc::from(vec![(subscribed_world, real ^ 0xDEAD_BEEF)]),
        });
        assert!(
            outs.iter().any(|o| matches!(
                o,
                ClientOutput::RequestResync {
                    world_subset: None,
                    ..
                }
            )),
            "bogus checksum must trigger a full RequestResync, got {outs:?}",
        );
    }

    /// Two storage-only worlds (`A`, `B`), one segment each. Local to this
    /// module (the sibling in `subscribe_protocol_tests` isn't visible here).
    fn build_two_world_universe() -> (Universe, WorldId, WorldId, SegmentId, SegmentId) {
        let mut universe = Universe::new();
        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
        let seg_b = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_b);
        let seg_b_id = universe.add_segment(world_b, seg_b).unwrap();
        (universe, world_a, world_b, seg_a_id, seg_b_id)
    }

    /// (a) End-to-end topology expansion: a mid-session `AddWorld` mints a new
    /// world (read-after-apply), an `AddWorldSegment` mints an empty shell in
    /// it, the server populates the shell via a normal segment-tier batch (the
    /// content channel, D1), the client subscribes to the new world and the
    /// bundle REPLACE-installs the populated segment, then a *client-origin*
    /// segment op against the new segment proves ownership — all while the new
    /// world's per-world `state_hash` stays in lockstep at every checksum
    /// boundary through the window.
    #[test]
    fn add_world_and_segment_topology_expansion_end_to_end() {
        let (universe, worlds, _segments) = build_three_world_universe();
        let cfg = SlotLimitConfigId(0);
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        // The client subscribes to world A only; it still mirrors every world's
        // metadata (welcome ships the full `UniverseContext`), just not their
        // content.
        let connect_outputs = register_client(&mut server, client_handle, &[worlds[0]]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![worlds[0]]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // --- Mint the new world. Monotonic universe (no removals) → the next
        // `WorldId` index equals the current count. Read-after-apply (D2).
        let new_world = WorldId(server.universe().world_count() as u16);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(9, 9, 9),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert!(
            server.universe().world(new_world).is_some(),
            "AddWorld minted the world on the server",
        );
        // Uniform apply (D4): the (still-unsubscribed) client mirrors the new
        // world's metadata via the broadcast op even before subscribing.
        assert!(
            client.universe().world(new_world).is_some(),
            "client mirrored the new world via the universe-op broadcast",
        );

        // --- Mint the empty segment shell in the new world (payload-free, D1).
        let new_seg = SegmentId::new(server.universe().next_segment() as u16, 0);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorldSegment {
                    world_id: new_world,
                },
                1,
            )
            .expect("schedule AddWorldSegment");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert_eq!(
            server.universe().world_for_segment(new_seg),
            Some(new_world),
            "AddWorldSegment minted the shell in the new world on the server",
        );
        assert_eq!(
            client.universe().world_for_segment(new_seg),
            Some(new_world),
            "client mirrored the segment shell via uniform apply (D4)",
        );

        // --- Populate the shell via the content channel (D1): a normal
        // server-origin segment-tier batch. The client is NOT subscribed to the
        // new world yet, so this broadcast is filtered — the content arrives
        // when the client subscribes.
        let (_h, sched) = server
            .schedule_server_mutation(
                new_world,
                new_seg,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(64, cfg),
                }],
                1,
            )
            .expect("populate the new segment");
        dispatch(&mut client, client_handle, &sched);
        drive_to_apply(&mut server, &mut client, client_handle);

        // --- Subscribe the client to the new world; the bundle REPLACE-installs
        // the populated segment.
        let sub_outs = server.process(ServerInput::ClientSubscribeWorld {
            client: client_handle,
            request: SubscribeWorld {
                request_id: ClientRequestId(1),
                world_id: new_world,
            },
        });
        dispatch(&mut client, client_handle, &sub_outs);
        let resync_outs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![new_world]),
        });
        dispatch(&mut client, client_handle, &resync_outs);
        // Ack the resync tick so the server clears the subscribe-driven
        // AwaitingResync (else the client-origin mutation below is rejected).
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });
        assert_eq!(
            client.universe().world_state_hash(new_world),
            server.universe().world_state_hash(new_world),
            "post-subscribe: new-world hash matches (bundle installed the content)",
        );

        // --- Client-origin segment op against the new segment proves ownership
        // after subscribing.
        let mut_outs = server.process(ServerInput::ClientMutation {
            client: client_handle,
            request: SegmentMutationRequest {
                request_id: 555,
                segment_id: new_seg,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(128, cfg),
                }],
            },
        });
        let accepted = mut_outs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. }
                    if scheduled.request_id == 555
            )
        });
        assert!(
            accepted,
            "client-origin mutation on the new segment must be accepted (ownership), got {mut_outs:?}",
        );
        dispatch(&mut client, client_handle, &mut_outs);

        // --- Drive the window; assert per-world hash lockstep on the new world
        // at every checksum boundary.
        for _ in 0..(CHECKSUM_INTERVAL_TICKS * 2 + 5) {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            let current = server.current_tick();
            if current > 0 && current.is_multiple_of(CHECKSUM_INTERVAL_TICKS) {
                assert_eq!(
                    client.universe().world_state_hash(new_world),
                    server.universe().world_state_hash(new_world),
                    "new-world hash diverged at tick {current}",
                );
            }
        }
        // The client-origin op applied on both peers.
        assert_eq!(
            client.universe().world_state_hash(new_world),
            server.universe().world_state_hash(new_world),
            "final new-world hash matches after the client-origin mutation",
        );
    }

    /// (b) A late-joiner connecting while an `AddWorld` **and** an
    /// `AddWorldSegment` are both in flight receives them through the
    /// connect-time in-flight replay and applies each at the same tick as the
    /// server — the minted `WorldId`/`SegmentId` match, and the boot world's
    /// hash never diverges across the applies. Mirrors the (b) shape.
    /// (`AddWorldSegment` targets the existing boot world, since D3 rejects a
    /// segment op naming a still-pending world at schedule time — D2
    /// read-after-apply.)
    #[test]
    fn late_joiner_applies_in_flight_world_ops_via_replay() {
        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let boot_world = universe.add_world(WorldCoords::default());
        let seg = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, boot_world);
        let _boot_seg = universe.add_segment(boot_world, seg).unwrap();

        let mut server = DedicatedServer::new(universe);
        let world_count_before = server.universe().world_count();
        let next_seg_before = server.universe().next_segment();
        let minted_world = WorldId(world_count_before as u16);
        let minted_seg = SegmentId::new(next_seg_before as u16, 0);

        // Schedule both ops BEFORE any client connects, with a delay large
        // enough to still be pending after the connect + resync handshake.
        server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(3, 4, 5),
                },
                6,
            )
            .expect("schedule AddWorld");
        server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorldSegment {
                    world_id: boot_world,
                },
                6,
            )
            .expect("schedule AddWorldSegment");

        // Connect the late-joiner. The connect stream must replay both pending
        // universe ops addressed to just this client.
        let client_handle = ClientHandle(1);
        let mut client = NetworkedClient::new();
        let connect_outputs = register_client(&mut server, client_handle, &[boot_world]);
        let replayed = connect_outputs
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    ServerOutput::BroadcastUniverseMutationScheduled { recipients, .. }
                        if recipients.contains(&client_handle)
                )
            })
            .count();
        assert_eq!(
            replayed, 2,
            "connect must replay both in-flight universe ops to the late-joiner",
        );
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![boot_world]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // Still pending — neither peer has minted yet.
        assert_eq!(server.universe().world_count(), world_count_before);
        assert!(client.universe().world(minted_world).is_none());

        // Drive past the apply tick, asserting the boot world's hash never
        // diverges across the in-flight applies.
        for _ in 0..10 {
            server.process(ServerInput::ClientTickAck {
                client: client_handle,
                tick: server.current_tick(),
            });
            let outs = server.try_tick();
            dispatch(&mut client, client_handle, &outs);
            assert_eq!(
                client.universe().world_state_hash(boot_world),
                server.universe().world_state_hash(boot_world),
                "boot-world hash diverged across the in-flight world-op applies",
            );
        }

        // Both peers applied both ops → identical mints (read-after-apply, no
        // wire mapping, D2).
        assert!(
            server.universe().world(minted_world).is_some(),
            "server minted the new world",
        );
        assert!(
            client.universe().world(minted_world).is_some(),
            "late-joiner minted the same new world",
        );
        assert_eq!(
            server.universe().world_for_segment(minted_seg),
            Some(boot_world),
        );
        assert_eq!(
            client.universe().world_for_segment(minted_seg),
            Some(boot_world),
            "late-joiner minted the same segment id in the boot world",
        );
    }

    /// (c) Uniform apply on an unsubscribed mirror (D4): a client never
    /// subscribed to the new world still materializes it + the empty segment
    /// shell via the broadcast op (universe ops are unfiltered), its
    /// universe-level bookkeeping (`world_for_segment`, next-mint parity)
    /// matches the server, and a later subscribe REPLACE-installs the world with
    /// no duplicate segment. The unsubscribed copy going stale (segment-tier
    /// traffic is filtered) is the documented `RemoveWorld`-class limitation.
    #[test]
    fn unsubscribed_client_uniform_apply_and_replace_reinstall() {
        let (universe, worlds, _segments) = build_three_world_universe();
        let cfg = SlotLimitConfigId(0);
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[worlds[0]]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![worlds[0]]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // AddWorld + AddWorldSegment; the client is subscribed to A only.
        let new_world = WorldId(server.universe().world_count() as u16);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(7, 0, 0),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        let new_seg = SegmentId::new(server.universe().next_segment() as u16, 0);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorldSegment {
                    world_id: new_world,
                },
                1,
            )
            .expect("schedule AddWorldSegment");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);

        // Uniform bookkeeping on the unsubscribed mirror.
        assert_eq!(
            client.universe().world_for_segment(new_seg),
            Some(new_world),
            "unsubscribed client knows the new segment's world (uniform apply)",
        );
        assert_eq!(
            client.universe().world_for_segment(new_seg),
            server.universe().world_for_segment(new_seg),
        );

        // Populate the shell (server-origin, filtered from the unsubscribed
        // client → its copy goes stale).
        let (_h, sched) = server
            .schedule_server_mutation(
                new_world,
                new_seg,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(80, cfg),
                }],
                1,
            )
            .expect("populate");
        dispatch(&mut client, client_handle, &sched);
        drive_to_apply(&mut server, &mut client, client_handle);

        // Next-mint parity via a subsequent universe op: both peers mint the
        // same next `WorldId` (the determinism-bearing cursor stays in
        // lockstep even though the client never subscribed).
        let next_world = WorldId(server.universe().world_count() as u16);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(8, 0, 0),
                },
                1,
            )
            .expect("schedule second AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert!(server.universe().world(next_world).is_some());
        assert!(
            client.universe().world(next_world).is_some(),
            "unsubscribed client minted the same next WorldId (cursor parity)",
        );

        // Now subscribe to the new world → REPLACE-install. The accumulated
        // stale shell is dropped, not merged: the world's hash converges and the
        // segment is present exactly once.
        let sub_outs = server.process(ServerInput::ClientSubscribeWorld {
            client: client_handle,
            request: SubscribeWorld {
                request_id: ClientRequestId(2),
                world_id: new_world,
            },
        });
        dispatch(&mut client, client_handle, &sub_outs);
        let resync_outs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![new_world]),
        });
        dispatch(&mut client, client_handle, &resync_outs);

        assert_eq!(
            client.universe().world_state_hash(new_world),
            server.universe().world_state_hash(new_world),
            "REPLACE-install converged the new world (no duplicate/merged segment)",
        );
        assert_eq!(
            client.universe().world_for_segment(new_seg),
            Some(new_world),
            "the single installed segment maps to the new world",
        );
    }

    /// (d) `WorldId` reuse pinning D6 latest-binding: `RemoveWorld(B)` frees
    /// `B`'s slot, a following `AddWorld` re-mints the **same** `WorldId(B)`
    /// (lowest freed index first), and a `AddWorldSegment(B)` scheduled last
    /// applies into the *re-minted* world — the op literally names `B`, and the
    /// deterministic latest-binding holds on both peers. All three clamp to the
    /// same apply tick; handle order == schedule order within the bucket.
    #[test]
    fn world_id_reuse_latest_binding_d6() {
        let (universe, world_a, world_b, _seg_a, _seg_b) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a, world_b]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a, world_b]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        let next_seg_before = server.universe().next_segment();
        let reminted_seg = SegmentId::new(next_seg_before as u16, 0);

        // Schedule order = handle order: RemoveWorld(B) → AddWorld (re-mints B)
        // → AddWorldSegment(B). Same delay → same apply bucket → applied in
        // handle order. Every schedule broadcast is dispatched so the client
        // queues + applies all three in lockstep.
        let (_h, outs) = server
            .schedule_server_universe_mutation(UniverseOp::RemoveWorld { world_id: world_b }, 1)
            .expect("schedule RemoveWorld");
        dispatch(&mut client, client_handle, &outs);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(42, 0, 0),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &outs);
        let (_h, outs) = server
            .schedule_server_universe_mutation(UniverseOp::AddWorldSegment { world_id: world_b }, 1)
            .expect("schedule AddWorldSegment — B still exists at schedule time");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);

        // B re-minted and the segment landed in it (latest-binding).
        assert!(
            server.universe().world(world_b).is_some(),
            "AddWorld re-minted the freed WorldId(B)",
        );
        assert_eq!(
            server.universe().world_for_segment(reminted_seg),
            Some(world_b),
            "the segment landed in the re-minted B (D6 latest-binding)",
        );
        assert_eq!(
            client.universe().world_for_segment(reminted_seg),
            Some(world_b),
            "client agrees on the latest-binding into the re-minted B",
        );
    }

    /// (d′) The pre-re-add window D3(a) guards, at the client level: a
    /// `RemoveWorld(B)` with no following `AddWorld`, then an
    /// `AddWorldSegment(B)` — the apply-time existence re-check no-ops
    /// uniformly on both peers (no segment minted, cursor unmoved). The reverse
    /// order isn't expressible (handles are monotonic). Sibling of the P1
    /// server-unit test, adding the real-client parity leg.
    #[test]
    fn add_world_segment_noops_into_removed_world_on_client() {
        let (universe, world_a, world_b, _seg_a, _seg_b) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a, world_b]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a, world_b]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        let next_seg_before = server.universe().next_segment();
        let (_h, outs) = server
            .schedule_server_universe_mutation(UniverseOp::RemoveWorld { world_id: world_b }, 1)
            .expect("schedule RemoveWorld");
        dispatch(&mut client, client_handle, &outs);
        let (_h, outs) = server
            .schedule_server_universe_mutation(UniverseOp::AddWorldSegment { world_id: world_b }, 1)
            .expect("schedule AddWorldSegment — B still exists at schedule time");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);

        assert!(server.universe().world(world_b).is_none(), "B removed");
        assert!(
            client.universe().world(world_b).is_none(),
            "client dropped B via the RemoveWorld op",
        );
        assert_eq!(
            server.universe().next_segment(),
            next_seg_before,
            "AddWorldSegment no-op'd into the removed world — cursor unmoved (server)",
        );
        assert_eq!(
            client.universe().next_segment(),
            next_seg_before,
            "client no-op'd identically — cursor unmoved (uniform apply, D4)",
        );
    }

    /// (e) The uniformity rule (D3): a server world `W` carrying **live
    /// power topology**, a client deliberately NOT subscribed to `W` (so its
    /// `W` is skeletal — empty power graph). `AddWorldSegment(W)` installs the
    /// empty shell identically on the unsubscribed mirror, because the
    /// payload-free op reads only universe-universal state (worlds map +
    /// cursor), never `W`'s per-world power graph. This reconstructs the exact
    /// scenario the rejected populated-payload design would have broken: it
    /// validated the segment against `W`'s `power_node_graph` and so
    /// diverged on the skeletal mirror.
    #[test]
    fn add_world_segment_uniform_under_partial_subscription_e() {
        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        // World A — plain storage; the client subscribes HERE.
        let world_a = universe.add_world(WorldCoords::new(0, 0, 0));
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let _seg_a = universe.add_segment(world_a, seg_a).unwrap();

        // World W — a powered segment with live power topology. The client is
        // NOT subscribed here, so its mirror of W has an empty power graph.
        // That skeletal premise is what gives this test its
        // discrimination (a populated payload citing `power_node` would
        // have failed only on this mirror); if `UniverseContext` ever ships
        // per-world power topology, re-establish the premise another way.
        let world_w = universe.add_world(WorldCoords::new(1, 0, 0));
        let power_node = factory_types::PowerNodeRef::new(
            world_w,
            universe.world_mut(world_w).unwrap().add_power_node(),
        );
        let _net = universe.network_for_node(power_node).unwrap();
        let generator = universe
            .world_mut(world_w)
            .unwrap()
            .add_passive_generator(100_000);
        universe
            .world_mut(world_w)
            .unwrap()
            .attach_passive_generator(generator, power_node)
            .unwrap();
        let seg_w = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world_w);
        let _seg_w = universe.add_segment(world_w, seg_w).unwrap();

        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);

        // The client mirrors W's metadata but has no segments/power for it.
        assert!(client.universe().world(world_w).is_some());

        // AddWorldSegment(W): uniform install on the unsubscribed mirror.
        let new_seg = SegmentId::new(server.universe().next_segment() as u16, 0);
        let (_h, outs) = server
            .schedule_server_universe_mutation(UniverseOp::AddWorldSegment { world_id: world_w }, 1)
            .expect("schedule AddWorldSegment(W)");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);

        assert_eq!(server.universe().world_for_segment(new_seg), Some(world_w),);
        assert_eq!(
            client.universe().world_for_segment(new_seg),
            Some(world_w),
            "unsubscribed client installed the shell identically (D3 uniformity — \
             the payload-free op never read W's skeletal power graph)",
        );

        // A subsequent universe-tier mint agrees on both peers.
        let next_world = WorldId(server.universe().world_count() as u16);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(2, 0, 0),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert!(server.universe().world(next_world).is_some());
        assert!(
            client.universe().world(next_world).is_some(),
            "subsequent mint agrees on the unsubscribed mirror (cursor parity)",
        );
    }

    /// (f1) Full-resync straddle — the D9 world-set reconcile drops the ghost.
    /// An established client holds `W`'s metadata (the welcome ships the full
    /// context) but subscribes to `A` only. A `RemoveWorld(W)` applies on the
    /// server while the client is mid-full-resync: the schedule broadcast is
    /// **buffered** during AwaitingResync and stale-discarded at
    /// `ResyncComplete` (`apply_at_tick <= at_tick`), so the buffered op never
    /// removes `W` — ONLY the D9 reconcile in the full-resync context does.
    /// Non-vacuity (verified by hand): neuter the `apply_universe_context`
    /// remove-absent loop and the ghost `W` survives, inflating the client's
    /// world count so the re-mint parity assert below fails.
    #[test]
    fn full_resync_straddle_drops_ghost_world_d9() {
        let (universe, world_a, world_w, _sa, _sw) = build_two_world_universe();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });
        assert!(
            client.universe().world(world_w).is_some(),
            "client holds W's metadata via the full welcome context",
        );

        // Schedule RemoveWorld(W); hold the schedule broadcast for the buffered
        // delivery during the resync window.
        let (_h, sched_remove) = server
            .schedule_server_universe_mutation(UniverseOp::RemoveWorld { world_id: world_w }, 1)
            .expect("schedule RemoveWorld");

        // Advance the server past the apply tick WITHOUT ticking the client (it
        // stays behind, still holding the W ghost). `force_tick` bypasses the
        // ack gate.
        for _ in 0..(factory_server::DEFAULT_MIN_APPLY_LATENCY as usize + 2) {
            let _ = server.force_tick();
        }
        assert!(
            server.universe().world(world_w).is_none(),
            "server removed W"
        );

        // Client enters a full resync; the buffered RemoveWorld arrives DURING
        // AwaitingResync (apply_at_tick <= the coming snapshot tick).
        force_full_resync(&mut client, world_a);
        dispatch(&mut client, client_handle, &sched_remove);

        // Full resync: context omits W; RemoveWorld already applied (not
        // replayed). The buffered op is stale-discarded; D9's context reconcile
        // is the sole remover.
        let resync = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        dispatch(&mut client, client_handle, &resync);
        assert!(
            client.universe().world(world_w).is_none(),
            "D9: the full-resync context dropped the ghost W",
        );

        // AddWorld re-mints W's freed slot in parity — a persisted ghost would
        // have pushed the client's mint to a fresh index (count divergence).
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(9, 9, 9),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert!(
            server.universe().world(world_w).is_some(),
            "server re-minted the freed WorldId(W)",
        );
        assert_eq!(
            client.universe().world_count(),
            server.universe().world_count(),
            "world-count parity after re-mint (a persisted ghost would inflate the client)",
        );
        assert!(
            client.universe().world(world_w).is_some(),
            "client re-minted the same WorldId(W) — mint parity, no ghost skew",
        );
    }

    /// (f2) Full-resync straddle — the D10 retained-queue clear kills a stale
    /// `AddWorld`. The client ingests an `AddWorld` schedule broadcast into the
    /// retained `scheduled_universe_mutations` queue, then (never ticking, so
    /// never draining it) enters a full resync while the server applies that
    /// `AddWorld` ≤ the snapshot tick. The op is in the context (not the
    /// replay); D10 clears the retained entry that would otherwise refire and
    /// mint a phantom world. Non-vacuity (verified by hand): neuter the
    /// `ResyncComplete { Full }` `scheduled_universe_mutations.clear()` and the
    /// retained `AddWorld` refires post-install, inflating the client's world
    /// count.
    #[test]
    fn full_resync_straddle_clears_retained_add_world_d10() {
        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let world_a = universe.add_world(WorldCoords::default());
        let seg = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let _seg = universe.add_segment(world_a, seg).unwrap();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });

        // Ingest an AddWorld schedule broadcast into the RETAINED queue (client
        // is Running, not yet AwaitingResync).
        let (_h, sched_add) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(5, 5, 5),
                },
                1,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &sched_add);

        // Server applies the AddWorld (force_tick, no client ticks → the client
        // never drains its retained copy).
        for _ in 0..(factory_server::DEFAULT_MIN_APPLY_LATENCY as usize + 2) {
            let _ = server.force_tick();
        }
        let server_world_count = server.universe().world_count();
        assert_eq!(server_world_count, 2, "server minted the new world");

        // Full resync straddles: context reflects the minted world; the applied
        // AddWorld is not in the replay. D10 clears the retained entry.
        force_full_resync(&mut client, world_a);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        dispatch(&mut client, client_handle, &resync);

        // Drive both peers forward past the retained op's apply tick; under D10
        // nothing refires.
        drive_ticks_dispatch(&mut server, &mut client, client_handle, 8);
        assert_eq!(
            client.universe().world_count(),
            server.universe().world_count(),
            "D10: no phantom world — the retained AddWorld was cleared, not refired",
        );

        // A subsequent AddWorld mints in parity on both peers.
        let next_world = WorldId(server.universe().world_count() as u16);
        let (_h, outs) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(6, 6, 6),
                },
                1,
            )
            .expect("schedule second AddWorld");
        dispatch(&mut client, client_handle, &outs);
        drive_to_apply(&mut server, &mut client, client_handle);
        assert!(server.universe().world(next_world).is_some());
        assert!(
            client.universe().world(next_world).is_some(),
            "post-clear mint parity — the cursor was never skewed by a phantom",
        );
    }

    /// (f3) Full-resync straddle — the D10 clear closes the cancel-leak
    /// case. A retained `AddWorld` (`apply_at_tick > at_tick`) is cancelled
    /// server-side in the `cancel_at_tick <= T_snap < apply_at_tick` window: the
    /// server drops it (absent from the replay), and the client's buffered
    /// `Cancelled` is stale-discarded — so nothing but the D10 clear kills the
    /// retained entry. Without the clear it refires the op the server cancelled,
    /// minting a phantom. Non-vacuity (verified by hand): neuter the clear and
    /// the retained `AddWorld` refires at its apply tick.
    #[test]
    fn full_resync_straddle_clears_cancelled_retained_add_world_d10() {
        let mut universe = Universe::new();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let world_a = universe.add_world(WorldCoords::default());
        let seg = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let _seg = universe.add_segment(world_a, seg).unwrap();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let connect_outputs = register_client(&mut server, client_handle, &[world_a]);
        let mut client = NetworkedClient::new();
        dispatch(&mut client, client_handle, &connect_outputs);
        let resync_outputs = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![world_a]),
        });
        dispatch(&mut client, client_handle, &resync_outputs);
        server.process(ServerInput::ClientTickAck {
            client: client_handle,
            tick: server.current_tick(),
        });

        // Retain an AddWorld with a far-future apply tick (apply_at_tick=10 >
        // the snapshot tick below).
        let (handle, sched_add) = server
            .schedule_server_universe_mutation(
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(5, 5, 5),
                },
                10,
            )
            .expect("schedule AddWorld");
        dispatch(&mut client, client_handle, &sched_add);

        // Cancel it server-side (cancel_at_tick = min(current+floor, apply-1) =
        // 3). The server drops it from pending → absent from the 2N replay.
        let cancel_outs = server
            .cancel_scheduled(handle)
            .expect("cancel the pending AddWorld");
        let cancelled = cancel_outs
            .iter()
            .find_map(|o| match o {
                ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled,
                } if recipients.contains(&client_handle) => Some(cancelled.clone()),
                _ => None,
            })
            .expect("cancel broadcasts a Cancelled to the client");

        // Advance the server into the leak window: cancel_at_tick(3) <=
        // T_snap(5) < apply_at_tick(10).
        for _ in 0..5 {
            let _ = server.force_tick();
        }
        assert_eq!(
            server.current_tick(),
            5,
            "snapshot straddles the leak window"
        );

        // Client enters the full resync; the buffered Cancelled arrives DURING
        // AwaitingResync (cancel_at_tick <= at_tick → stale-discarded, so it
        // never removes the retained entry).
        force_full_resync(&mut client, world_a);
        let _ = client.process(ClientInput::ReceiveCancelled(cancelled));

        let resync = server.process(ServerInput::ClientRequestResync {
            client: client_handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        dispatch(&mut client, client_handle, &resync);

        // Drive both peers well past apply_at_tick=10; under D10 the cleared
        // entry cannot refire.
        drive_ticks_dispatch(&mut server, &mut client, client_handle, 12);
        assert_eq!(
            client.universe().world_count(),
            server.universe().world_count(),
            "D10: the cancelled retained AddWorld died with the clear — no phantom refire",
        );
        assert_eq!(
            server.universe().world_count(),
            1,
            "server never minted the cancelled world",
        );
    }
}

#[cfg(test)]
mod broadcast_filter_tests {
    use super::*;
    use factory_protocol::mutation::{SegmentMutationRequest, SegmentOp};
    use factory_spatial::WorldCoords;
    use factory_types::StorageRef;

    /// Two clients, each subscribed to their own disjoint world.
    /// Mutations submitted by client A on world A's segment must NOT
    /// land in client B's broadcast list (and vice-versa) — every
    /// fan-out point honors the per-world subscription filter
    /// consistently.
    #[test]
    fn two_clients_disjoint_worlds_dont_see_each_others_mutations() {
        let mut universe = Universe::new();
        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
        let seg_b = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_b);
        let seg_b_id = universe.add_segment(world_b, seg_b).unwrap();

        let mut server = DedicatedServer::new(universe);
        let client_a = ClientHandle(1);
        let client_b = ClientHandle(2);
        let _ = server.register_client_for_test(client_a, &[world_a]);
        let _ = server.register_client_for_test(client_b, &[world_b]);

        // Client A submits a mutation on world A's segment.
        let outputs = server.process(ServerInput::ClientMutation {
            client: client_a,
            request: SegmentMutationRequest {
                request_id: 100,
                segment_id: seg_a_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: factory_core::world::StorageSpec::new(50, cfg),
                }],
            },
        });

        // Schedule-time filter: only client_a should be in the recipients
        // (the world is exclusive to client_a's subscription).
        let scheduled = outputs.iter().find_map(|o| match o {
            ServerOutput::BroadcastSegmentMutationScheduled {
                recipients,
                scheduled,
            } if scheduled.request_id == 100 => Some(recipients.clone()),
            _ => None,
        });
        let scheduled =
            scheduled.expect("expected BroadcastSegmentMutationScheduled for request_id=100");
        assert!(
            scheduled.contains(&client_a),
            "scheduling client must be a recipient, got {:?}",
            scheduled
        );
        assert!(
            !scheduled.contains(&client_b),
            "client_b must NOT be a recipient (subscribed to world_b only), got {:?}",
            scheduled
        );

        // Apply-time filter: the mutation was submitted at tick 0 and the
        // min_apply_latency floor is 3, so it applies on the 3rd force_tick.
        // Count client_a's `segment_mutations_applied` per tick. SendTick to
        // client_b must always have an empty list (the world A mutation does
        // not concern world B); SendTick to client_a includes it only on the
        // apply tick.
        let count_applied = |outputs: &[ServerOutput]| -> (usize, usize) {
            let mut a = 0;
            let mut b = 0;
            for o in outputs {
                if let ServerOutput::SendTick {
                    client,
                    segment_mutations_applied,
                    ..
                } = o
                {
                    if *client == client_a {
                        a = segment_mutations_applied.len();
                    } else if *client == client_b {
                        b = segment_mutations_applied.len();
                    }
                }
            }
            (a, b)
        };

        // Ticks 1 and 2 are lead-in — nothing applied yet for either client.
        let (a1, b1) = count_applied(&server.force_tick());
        assert_eq!(a1, 0, "tick 1: not applied yet");
        assert_eq!(b1, 0, "tick 1: client_b never sees world A mutations");
        let (a2, b2) = count_applied(&server.force_tick());
        assert_eq!(a2, 0, "tick 2: not applied yet");
        assert_eq!(b2, 0, "tick 2: client_b never sees world A mutations");

        // Tick 3 (apply_at_tick): the mutation applies.
        let (a_count, b_count) = count_applied(&server.force_tick());
        assert_eq!(
            a_count, 1,
            "client_a must see the world A mutation in SendTick"
        );
        assert_eq!(
            b_count, 0,
            "client_b must NOT see world A mutations in SendTick (subscribed to world_b only)"
        );

        // Belt-and-suspenders: starting state confirms the segments live
        // on the right worlds. (No assert on seg_b_id usage — just keep
        // the binding alive so an over-eager reformat doesn't drop the
        // setup symbol.)
        let _ = StorageRef::new(seg_b_id, factory_types::StorageId(0));
    }

    /// Cancel-time filter: cancellation broadcast for a handle scoped
    /// to world A's segment must reach client_a only.
    #[test]
    fn cancel_filter_targets_only_subscribers_of_owning_world() {
        let mut universe = Universe::new();
        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
        let seg_b = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_b);
        let _ = universe.add_segment(world_b, seg_b).unwrap();

        let mut server = DedicatedServer::new(universe);
        let client_a = ClientHandle(1);
        let client_b = ClientHandle(2);
        let _ = server.register_client_for_test(client_a, &[world_a]);
        let _ = server.register_client_for_test(client_b, &[world_b]);

        // Schedule a server-origin mutation on world A; cancel before apply.
        let (handle, _outs) = server
            .schedule_server_mutation(
                world_a,
                seg_a_id,
                vec![SegmentOp::AddStorage {
                    spec: factory_core::world::StorageSpec::new(50, cfg),
                }],
                10, // far-future apply tick
            )
            .expect("schedule must succeed");

        let outputs = server
            .cancel_scheduled(handle)
            .expect("cancel must succeed");
        let cancelled = outputs.iter().find_map(|o| match o {
            ServerOutput::BroadcastCancelled {
                recipients,
                cancelled,
            } if cancelled.handle == handle => Some(recipients.clone()),
            _ => None,
        });
        let cancelled = cancelled.expect("expected BroadcastCancelled for the handle");
        assert!(
            cancelled.contains(&client_a),
            "world_a subscriber must receive the cancel, got {:?}",
            cancelled
        );
        assert!(
            !cancelled.contains(&client_b),
            "world_b subscriber must NOT receive the world_a cancel, got {:?}",
            cancelled
        );
    }

    /// Regression pin: explicit-cancel
    /// routing. If a Segment-family entry's target segment was
    /// tombstoned between schedule and the explicit `cancel_scheduled`
    /// call, a recipient lookup via
    /// `recipients_for_segment(universe, self, entry.wire.segment_id)`
    /// would resolve via `Universe::world_for_segment(...)` —
    /// returning `None` for tombstoned segments and yielding an empty
    /// recipient list. Clients holding the scheduled handle would
    /// never see the terminal `Cancelled` broadcast.
    ///
    /// `entry.owning_world` (captured at schedule time)
    /// routes the cancel via
    /// `recipients_for_world(...)`, which is segment-tombstoning-
    /// invariant. Mirrors the apply-failure path inside
    /// `apply_pending_mutations_impl`.
    #[test]
    fn cancel_for_tombstoned_segment_still_broadcasts_to_owning_world() {
        let mut universe = Universe::new();
        let world_a = universe.add_world(WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_a);
        let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
        let seg_b = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world_b);
        let _ = universe.add_segment(world_b, seg_b).unwrap();

        // Schedule far enough out that we have ticks of slack to remove
        // the segment before the cancel deadline.
        let mut server = DedicatedServer::new(universe);
        let client_a = ClientHandle(1);
        let client_b = ClientHandle(2);
        let _ = server.register_client_for_test(client_a, &[world_a]);
        let _ = server.register_client_for_test(client_b, &[world_b]);

        let (handle, _outs) = server
            .schedule_server_mutation(
                world_a,
                seg_a_id,
                vec![SegmentOp::AddStorage {
                    spec: factory_core::world::StorageSpec::new(50, cfg),
                }],
                10,
            )
            .expect("schedule must succeed");

        // Tombstone the segment between schedule and cancel — the
        // paired removal path mirrors any real removal pipeline.
        {
            let (universe, spatial) = server.universe_and_spatial_both_mut();
            spatial.remove_segment(universe, seg_a_id);
        }

        let outputs = server
            .cancel_scheduled(handle)
            .expect("cancel must succeed");
        let recipients = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled,
                } if cancelled.handle == handle => Some(recipients.clone()),
                _ => None,
            })
            .expect("expected BroadcastCancelled for the handle");
        assert!(
            recipients.contains(&client_a),
            "world_a subscriber MUST receive the cancel even when the segment is \
             tombstoned — an empty recipient list leaves the originator with \
             a phantom scheduled entry. Got {:?}",
            recipients
        );
        assert!(
            !recipients.contains(&client_b),
            "world_b subscriber must NOT receive the world_a cancel, got {:?}",
            recipients
        );
    }
}

// =============================================================================
// Boot-path tests
// =============================================================================
//
// The boot flow is:
// 1. `ClientConnected` registers the client with empty subscriptions
//    and emits a `SendWelcome` with empty `assigned_worlds`.
// 2. `ClientSubscribeWorld` populates the client's subscription set
//    one world at a time.
// 3. `SendWorldSubscribed` ack — client mirrors into its
//    `assigned_worlds` via the [`ClientInput::ReceiveWorldSubscribed`]
//    handler.
//
// Snapshot delivery is on-demand via `ClientRequestResync` — no
// connect-time snapshot ship.

#[cfg(test)]
mod boot_migration_tests {
    use super::*;
    use factory_client::{ClientInput, NetworkedClient};
    use factory_protocol::{ServerWelcome, SubscribeWorld};
    use factory_spatial::WorldCoords;
    use factory_types::WorldId;

    fn build_universe_with_world() -> (Universe, WorldId) {
        let mut universe = Universe::new();
        let world = universe.add_world(WorldCoords::default());
        (universe, world)
    }

    /// `ClientConnected` registers the client and emits an empty
    /// `SendWelcome`. No snapshot, no per-world state — those arrive
    /// via subsequent `ClientSubscribeWorld` and `ClientRequestResync`.
    #[test]
    fn client_connected_emits_empty_welcome() {
        let (universe, _world) = build_universe_with_world();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);
        let outputs = server.process(ServerInput::ClientConnected {
            client: client_handle,
        });
        let welcome = outputs.iter().find_map(|o| match o {
            ServerOutput::SendWelcome {
                client,
                assigned_worlds,
                initial_tick,
            } if *client == client_handle => Some(ServerWelcome {
                assigned_worlds: assigned_worlds.clone(),
                initial_tick: *initial_tick,
                // The embedder stamps its build-compat descriptor; these tests
                // exercise welcome semantics, not the check.
                build_compat: factory_protocol::local_build_compat(vec![
                    factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY,
                ]),
            }),
            _ => None,
        });
        let welcome = welcome.expect("ClientConnected must emit SendWelcome");
        assert!(welcome.assigned_worlds.is_empty());
        // ClientConnected emits SendUniverseContext (boot-tier
        // payload) but never a `SendWorldSnapshot` (per-world bundles ride
        // the resync stream).
        let world_snapshot_emitted = outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::SendWorldSnapshot { .. }));
        assert!(
            !world_snapshot_emitted,
            "ClientConnected must NOT emit a per-world snapshot \
             (snapshot delivery is on-demand via ClientRequestResync)"
        );
    }

    /// Full boot: ClientConnected → empty welcome → SubscribeWorld →
    /// `WorldSubscribed` ack → client populates `assigned_worlds`.
    #[test]
    fn subscribe_after_empty_welcome_populates_assigned_worlds() {
        let (universe, world) = build_universe_with_world();
        let mut server = DedicatedServer::new(universe);
        let client_handle = ClientHandle(1);

        // Connect with empty world set — the new welcome semantics.
        let outputs = server.process(ServerInput::ClientConnected {
            client: client_handle,
        });
        let welcome = outputs.iter().find_map(|o| match o {
            ServerOutput::SendWelcome {
                client,
                assigned_worlds,
                initial_tick,
            } if *client == client_handle => Some(ServerWelcome {
                assigned_worlds: assigned_worlds.clone(),
                initial_tick: *initial_tick,
                // The embedder stamps its build-compat descriptor; these tests
                // exercise welcome semantics, not the check.
                build_compat: factory_protocol::local_build_compat(vec![
                    factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY,
                ]),
            }),
            _ => None,
        });
        let welcome = welcome.expect("empty ClientConnected must still emit SendWelcome");
        assert!(welcome.assigned_worlds.is_empty());

        let mut client = NetworkedClient::new();
        let _ = client.process(ClientInput::ReceiveWelcome {
            assigned_worlds: welcome.assigned_worlds,
            initial_tick: welcome.initial_tick,
        });
        assert!(
            client.assigned_worlds().is_empty(),
            "empty welcome must leave assigned_worlds empty"
        );

        // Client subscribes — produces SendSubscribeWorld output.
        let (request_id, client_outs) = client.subscribe_world(world).unwrap();
        assert_eq!(client_outs.len(), 1);
        let subscribe_request = match &client_outs[0] {
            factory_client::ClientOutput::SendSubscribeWorld(req) => req.clone(),
            other => panic!("expected SendSubscribeWorld, got {:?}", other),
        };
        assert_eq!(subscribe_request.request_id, request_id);
        assert_eq!(subscribe_request.world_id, world);

        // Server acks.
        let outputs = server.process(ServerInput::ClientSubscribeWorld {
            client: client_handle,
            request: SubscribeWorld {
                request_id,
                world_id: world,
            },
        });
        let ack = outputs.iter().find_map(|o| match o {
            ServerOutput::SendWorldSubscribed { client, ack } if *client == client_handle => {
                Some(ack.clone())
            }
            _ => None,
        });
        let ack = ack.expect("subscribe must succeed for an existing world");

        // Client receives ack — `assigned_worlds` populates AND auto-emits
        // a RequestResync. Without the
        // resync, subsequent SendTicks would carry the world's mutations
        // before the client has authoritative segment state.
        let ack_outputs = client.process(ClientInput::ReceiveWorldSubscribed(ack));
        assert_eq!(client.assigned_worlds(), &[world]);
        let resync_emitted = ack_outputs.iter().any(|o| {
            matches!(
                o,
                factory_client::ClientOutput::RequestResync { local_checksum, .. }
                    if local_checksum.is_none()
            )
        });
        assert!(
            resync_emitted,
            "fresh subscribe must auto-emit RequestResync, got {:?}",
            ack_outputs
        );
    }

    /// Subscribe-rejected surfaces as `WorldSubscriptionRejected` for
    /// the game layer; no state change.
    #[test]
    fn subscribe_rejected_surfaces_as_client_output() {
        let mut client = NetworkedClient::new();
        let bogus = WorldId(999);
        let (req_id, _) = client.subscribe_world(bogus).unwrap();

        let outputs = client.process(ClientInput::ReceiveSubscribeRejected(
            factory_protocol::SubscribeRejected {
                request_id: req_id,
                world_id: bogus,
                reason: factory_protocol::SubscribeRejectionReason::WorldNotFound,
            },
        ));
        let rejected = outputs.iter().any(|o| {
            matches!(
                o,
                factory_client::ClientOutput::WorldSubscriptionRejected {
                    request_id: rid, world_id: w, reason: _,
                } if *rid == req_id && *w == bogus
            )
        });
        assert!(
            rejected,
            "expected WorldSubscriptionRejected, got {:?}",
            outputs
        );
        assert!(
            client.assigned_worlds().is_empty(),
            "rejected subscribe must not populate assigned_worlds"
        );
    }
}

// =============================================================================
// Construction-ghost MVP vertical slice
// =============================================================================

/// Zero-energy, fixed-10-tick construction transport config: preserves the
/// legacy fixed build-travel timing (the removed `CONSTRUCTION_BUILD_TICKS
/// = 10`) this suite's assertions were written against, for both local and
/// global trips. Zero energy means the dispatch power gate passes with no
/// real power buffer backing the depot.
fn zero_energy_ten_tick_transport_cost() -> factory_drone::TransportCostConfig {
    factory_drone::TransportCostConfig {
        local_static_energy: 0,
        local_energy_per_distance: 0,
        local_static_ticks: 10,
        local_distance_per_tick: 0,
        global_static_energy: 0,
        global_energy_per_distance: 0,
        global_static_ticks: 10,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    }
}

/// Places a zero-cost construction depot in `world` (anchored to `segment`,
/// at the origin) with `total` construction drones, plus the
/// [`zero_energy_ten_tick_transport_cost`] config — construction dispatch
/// requires a per-world depot (no depot ⇒ ghosts sit queued), and with the
/// zero-energy config the power gate passes with `PowerBufferId::NONE`
/// (no core buffer entity needed).
///
/// Uses the trusted direct seams on `SpatialSim` (no wire validation), so in
/// client-server tests it MUST run during world setup, **before any client
/// joins**: the depot + transport config are replicated, hashed state and
/// ride the resync snapshot into every mirror. Mid-stream placement while
/// clients are connected must use the wire op
/// (`GhostOp::PlaceConstructionDepot`) instead.
fn place_zero_cost_depot(
    spatial: &mut factory_drone::SpatialSim,
    world: WorldId,
    segment: SegmentId,
    total: u16,
) {
    spatial.set_construction_transport_cost(world, zero_energy_ten_tick_transport_cost());
    assert!(
        spatial.place_construction_depot(
            world,
            factory_drone::ConstructionDepot {
                segment,
                coords: factory_spatial::GlobalPosition::at_origin(0, 0),
                pool: factory_drone::ConstructionDronePool {
                    total,
                    in_flight: 0,
                },
                material_station: factory_drone::ConstructionDepot::NO_MATERIAL_STATION,
                material_station_generation: 0,
                power_buffer: factory_types::PowerBufferId::NONE,
                power_buffer_generation: factory_types::PowerBufferGeneration::ZERO,
            },
        ),
        "world already had a construction depot"
    );
}

/// Asserts a single client is BYTE-IDENTICAL to the server: the combined
/// determinism `state_hash` (the real oracle), plus the per-world core
/// ([`Universe::world_state_hash`]) and spatial
/// ([`SpatialSim::world_state_hash`]) checksums for `world` (the per-world
/// hashes sharpen a failure to core-vs-spatial). Shared by the
/// [`TestHarness`] standing invariant (`assert_clients_converged`) and the
/// construction lockstep tests (`assert_two_client_converge`), so both
/// check the same thing one way. The server hashes are recomputed per call —
/// negligible at test scale (1–2 clients).
fn assert_server_client_converged(
    server: &DedicatedServer,
    client: &NetworkedClient,
    world: WorldId,
    label: &str,
) {
    assert_eq!(
        server.spatial().state_hash(server.universe()),
        client.spatial().state_hash(client.universe()),
        "{label}: combined state_hash diverged"
    );
    assert_eq!(
        server.universe().world_state_hash(world),
        client.universe().world_state_hash(world),
        "{label}: core world_state_hash diverged"
    );
    assert_eq!(
        server.spatial().world_state_hash(server.universe(), world),
        client.spatial().world_state_hash(client.universe(), world),
        "{label}: spatial world_state_hash diverged"
    );
}

/// Asserts the server and both clients converge — the construction-state
/// lockstep oracle. Delegates the byte-identity checks (combined `state_hash`
/// plus per-world core/spatial `world_state_hash`) to
/// [`assert_server_client_converged`], then adds a sharper construction-specific
/// message on the per-world build queue (which `SpatialSim::world_state_hash`
/// already folds — this is a redundant but more legible check on the ghost
/// state the test exercises). Convergence holds because the clients joined via
/// full resync (byte-identical) and run in lockstep.
fn assert_two_client_converge(
    server: &DedicatedServer,
    a: &NetworkedClient,
    b: &NetworkedClient,
    world: WorldId,
    label: &str,
) {
    let s_queue = server.spatial().construction().world_build_queue(world);
    for (name, c) in [("A", a), ("B", b)] {
        assert_server_client_converged(server, c, world, &format!("{label} (client {name})"));
        assert_eq!(
            s_queue,
            c.spatial().construction().world_build_queue(world),
            "{label}: build queue diverged on client {name}"
        );
    }
}

/// Full vertical slice across a 2-client deployment (byte-identical
/// clients via full resync): a server-origin `PlaceGhost` replicates to both
/// clients via the spatial frame, the depot's drone flies out (10 ticks under
/// the zero-cost test config), the server
/// bridge schedules the born-config `Add`, it applies at the identical tick
/// on the server + both clients (the real entity appears), and the
/// replicated ghost is dropped by handle-match the same tick — with the
/// per-world core + spatial checksums matching throughout (the determinism
/// bar).
#[test]
fn construction_ghost_places_builds_and_converges_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Clients resync byte-identical from tick 0 — no warm-up ticks.
    // The segment was added core-only (`universe.add_segment`), so the
    // server's `segment_spatial` entry is not materialized until the first
    // tick's reconcile; but `SpatialSim::world_state_hash` now SEEDS that
    // missing entry (matching the snapshot the resync ships into the client),
    // so the spatial baseline converges immediately. The old `force_tick(×5)`
    // workaround for this exact asymmetry is no longer needed.
    // Place a 1-drone construction depot BEFORE the clients join, so the
    // depot + transport config ride their resync bundle (server seeds,
    // clients learn via resync); without a depot the ghost would never
    // dispatch.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);

    // Baseline: full resync makes both clients byte-identical to the server.
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Server-origin placement: a born-config storage to build in the segment.
    let spec = ConstructionSpec::Storage(StorageSpec::new(50, cfg));
    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        spec.into(),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );

    // Drive until the born-config Add applies (placement → dispatch → arrival →
    // scheduled Add → apply). The checksums must converge on EVERY tick: the
    // ghost rows + build queue replicate, and the same-tick teardown keeps
    // them in lockstep with the born entity (no flicker).
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));
        if server.universe().storage_count(segment_id).unwrap() > storage_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        built_tick.is_some(),
        "born-config Add never applied in window"
    );

    // The real entity appeared on the server and BOTH clients (same count).
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1
    );
    assert_eq!(
        a.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "client A built the entity"
    );
    assert_eq!(
        b.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "client B built the entity"
    );

    // The ghost is gone everywhere (build queue drained) — server + clients.
    assert!(
        server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty(),
        "server ghost torn down after build"
    );
    for (name, c) in [("A", &a), ("B", &b)] {
        assert!(
            c.spatial()
                .construction()
                .world_build_queue(world)
                .is_empty(),
            "client {name} ghost torn down after build"
        );
    }

    // Run well past the first CHECKSUM_INTERVAL tick (32): stays converged
    // and no second entity is built (the flight arrives + commits exactly once).
    for i in 0..15 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("post-build tick {i}"));
    }
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "exactly one entity built (the flight committed once at arrival)"
    );
}

/// A client that
/// **late-joins via full resync while a ghost is `Building`** (the drone
/// arrived, the born-config `Add` is scheduled but not yet applied, so the live
/// `GhostCommitting` fired *before* the join) must still tear the ghost down by
/// handle-match when that `Add` applies. The `add_handle → ghost` linkage is
/// learned only from live `GhostCommitting` and **cleared on full resync**, so
/// the late-joiner rebuilds it from the canonical `Building` rows (which carry
/// `add_handle`). Without the rebuild, the late-joiner would keep the ghost
/// after the server drops it → per-world spatial checksum divergence.
///
/// A large `construction_build_time` widens the `Building` window so there is a
/// deterministic interval to late-join into.
#[test]
fn construction_ghost_late_join_mid_building_tears_down_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    // Wide build time: the `Add` applies ~20 ticks after arrival, so the ghost
    // sits `Building` long enough to late-join into.
    server.spatial_mut().set_construction_build_time(world, 20);

    let handle_a = ClientHandle(1);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    assert_server_client_converged(&server, &a, world, "baseline A");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Server-origin placement of a born-config storage.
    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into(),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );

    // The first ghost lands at sequence 0; "Building" means the drone arrived and
    // the born-config `Add` is scheduled (not yet applied).
    let ghost_building = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| {
                matches!(
                    arc.lock().unwrap().ghosts().state(0),
                    Some(factory_drone::GhostState::Building { .. })
                )
            })
            .unwrap_or(false)
    };

    // Drive A until the ghost is Building, then late-join C *mid-Building*.
    let mut c: Option<NetworkedClient> = None;
    let mut built_tick = None;
    for i in 0..80 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        if let Some(ref mut c) = c {
            dispatch_to_client(&mut server, &outs, ClientHandle(3), c);
        }
        assert_server_client_converged(&server, &a, world, &format!("A tick {i}"));
        if let Some(ref c) = c {
            assert_server_client_converged(&server, c, world, &format!("C tick {i}"));
        }

        // Late-join C the first tick the ghost is Building (and before the Add
        // applies). C missed the live `GhostCommitting`, so it must rebuild the
        // teardown linkage from the rehydrated `Building` rows.
        if c.is_none() && ghost_building(server.spatial()) {
            let late = join_client_via_snapshot(&mut server, ClientHandle(3), segment_id);
            // C rehydrated the in-flight build: a `Building` ghost, no entity yet.
            assert!(
                ghost_building(late.spatial()),
                "C rehydrated the Building ghost"
            );
            assert_eq!(
                late.world(world)
                    .unwrap()
                    .storage_count(segment_id)
                    .unwrap(),
                storage_before,
                "C: entity not built yet at join"
            );
            assert_server_client_converged(&server, &late, world, "C at join");
            c = Some(late);
        }

        if server.universe().storage_count(segment_id).unwrap() > storage_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }

    let mut c = c.expect("ghost reached Building so C late-joined");
    assert!(built_tick.is_some(), "born-config Add applied in window");

    // The entity appeared on the server, A, and the LATE-JOINER C.
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1
    );
    assert_eq!(
        a.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "A built the entity"
    );
    assert_eq!(
        c.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "late-joiner C built the entity"
    );

    // The ghost was torn down on every peer — including C, the late-joiner that
    // rebuilt its `ghost_add_handles` from the `Building` rows (the BLOCKING fix).
    for (name, sp) in [
        ("server", server.spatial()),
        ("A", a.spatial()),
        ("C", c.spatial()),
    ] {
        assert!(
            sp.construction().world_build_queue(world).is_empty(),
            "{name} ghost torn down after build"
        );
        assert!(
            sp.segment_spatial(segment_id)
                .map(|arc| arc.lock().unwrap().ghosts().active_count() == 0)
                .unwrap_or(true),
            "{name} ghost row removed after build"
        );
    }

    // Stays converged past the checksum interval; exactly one entity built.
    for i in 0..20 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, ClientHandle(3), &mut c);
        assert_server_client_converged(&server, &a, world, &format!("post A {i}"));
        assert_server_client_converged(&server, &c, world, &format!("post C {i}"));
    }
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "exactly one entity built"
    );
}

/// Cancel-of-committed-`Add`. With a wide build time the ghost
/// sits `Building` (drone arrived, born-config `Add` scheduled) for many ticks; a
/// `CancelGhost` submitted in that window cancels the scheduled `Add` (a
/// tick-aligned `BroadcastCancelled`) so **no entity is ever built** and the ghost
/// drops on every peer — the per-world checksums converging on every tick.
#[test]
fn construction_ghost_cancel_committed_add_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    server.spatial_mut().set_construction_build_time(world, 20);

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Server-origin placement.
    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into(),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );
    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);

    let ghost_building = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| {
                matches!(
                    arc.lock().unwrap().ghosts().state(0),
                    Some(factory_drone::GhostState::Building { .. })
                )
            })
            .unwrap_or(false)
    };

    let mut cancel_submitted = false;
    for i in 0..80 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // The first tick the ghost is Building, submit a cancel (client A). With
        // build_time 20 the apply lands well inside the window ⇒ committed-Add
        // cancel.
        if ghost_building(server.spatial()) && !cancel_submitted {
            let cancel_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::CancelGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cancel_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            cancel_submitted = true;
        }
    }
    assert!(
        cancel_submitted,
        "the ghost reached Building and a cancel was sent"
    );

    // The committed Add was cancelled — NO entity built on any peer.
    for (name, sc) in [
        (
            "server",
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(sc, storage_before, "{name} built NO entity (Add cancelled)");
    }

    // The ghost dropped on every peer.
    for (name, sp) in [
        ("server", server.spatial()),
        ("A", a.spatial()),
        ("B", b.spatial()),
    ] {
        assert!(
            sp.construction().world_build_queue(world).is_empty(),
            "{name} build queue empty"
        );
        assert!(
            sp.segment_spatial(segment_id)
                .map(|arc| arc.lock().unwrap().ghosts().active_count() == 0)
                .unwrap_or(true),
            "{name} ghost row removed (cancel-of-committed-Add)"
        );
    }
}

/// The window-CLOSED twin of
/// [`construction_ghost_cancel_committed_add_two_clients`]: with
/// `build_time < floor` the born-config `Add` is clamped up to the apply floor
/// (`add_apply_tick = arrival + 1 + max(build_time, floor) = arrival + 1 + floor`),
/// so a `CancelGhost` submitted the moment the ghost is `Building` cannot outrun
/// the `Add` (its own apply latency is the same floor) — the cancel **locks**, the
/// build **wins**, and the entity is built on every peer. Exercises the
/// `.max(floor)` clamp-up branch end-to-end (the existing tests all use
/// `build_time > floor`).
#[test]
fn construction_ghost_cancel_committed_add_locks_when_build_time_below_floor() {
    let world = WorldId(0);
    let floor = 5;
    let (mut server, segment_id, cfg) = setup_production_server_with_floor(floor);
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    // build_time (2) < floor (5): the schedule clamps up to the floor, closing the
    // cancel-of-committed-`Add` window.
    server.spatial_mut().set_construction_build_time(world, 2);

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into(),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );
    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);

    let ghost_building = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| {
                matches!(
                    arc.lock().unwrap().ghosts().state(0),
                    Some(factory_drone::GhostState::Building { .. })
                )
            })
            .unwrap_or(false)
    };

    let mut cancel_submitted = false;
    for i in 0..80 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // Submit the cancel the instant the ghost is Building — the promptest
        // possible cancel. Because build_time <= floor it still can't beat the
        // (clamped) Add, so it locks.
        if ghost_building(server.spatial()) && !cancel_submitted {
            let cancel_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::CancelGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cancel_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            cancel_submitted = true;
        }
    }
    assert!(
        cancel_submitted,
        "the ghost reached Building and a cancel was sent"
    );

    // The build won the race: exactly one entity built on every peer.
    for (name, sc) in [
        (
            "server",
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(
            sc,
            storage_before + 1,
            "{name} built the entity (cancel locked — build_time <= floor)"
        );
    }

    // The ghost dropped on every peer — via the Add's handle-match teardown, not
    // the (locked) cancel.
    for (name, sp) in [
        ("server", server.spatial()),
        ("A", a.spatial()),
        ("B", b.spatial()),
    ] {
        assert!(
            sp.segment_spatial(segment_id)
                .map(|arc| arc.lock().unwrap().ghosts().active_count() == 0)
                .unwrap_or(true),
            "{name} ghost row removed (built, not cancelled)"
        );
    }
}

/// The **placing client can quit
/// and drones keep building**. Client A places a ghost; once the build is under
/// way A disconnects; the server keeps ticking and the born-config entity still
/// materializes; a late-joining client C sees the real entity (no ghost).
#[test]
fn construction_ghost_placer_disconnects_build_completes_v1() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    server.spatial_mut().set_construction_build_time(world, 8);

    let handle_a = ClientHandle(1);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Client A places a born-config storage (world-scoped, client-origin).
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);

    // Tick until the build is committed (the ghost reached `Building`, so the
    // place applied + the drone arrived), THEN disconnect A. A's disconnect
    // cancels only A's *own* scheduled ops; the ghost + the server-origin
    // born-config `Add` are server-owned and unaffected.
    let ghost_building = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| {
                matches!(
                    arc.lock().unwrap().ghosts().state(0),
                    Some(factory_drone::GhostState::Building { .. })
                )
            })
            .unwrap_or(false)
    };
    let mut disconnected = false;
    let mut built_tick = None;
    for i in 0..80 {
        let outs = server.force_tick();
        if !disconnected {
            dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        }
        if !disconnected && ghost_building(server.spatial()) {
            // The placer quits mid-build.
            server.process(factory_server::ServerInput::ClientDisconnected { client: handle_a });
            disconnected = true;
        }
        if server.universe().storage_count(segment_id).unwrap() > storage_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        disconnected,
        "the build reached Building and A disconnected"
    );
    assert!(
        built_tick.is_some(),
        "the build completed on the server AFTER the placer disconnected"
    );
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "the server built the entity despite the placer leaving"
    );
    assert!(
        server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty(),
        "the ghost was torn down on build completion"
    );

    // A late-joiner sees the real entity + no ghost (the build outlived the placer).
    let c = join_client_via_snapshot(&mut server, ClientHandle(9), segment_id);
    assert_server_client_converged(&server, &c, world, "late-joiner after disconnect-build");
    assert_eq!(
        c.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "late-joiner C sees the entity the disconnected placer's ghost built"
    );
}

/// The SimHost `SpatialSnapshot` save round-trips the full
/// mid-build construction state — a `Building { add_apply_tick, add_handle }`
/// ghost, the per-world build time, the depot (with its pool), the transport
/// config, and any in-flight flight — so a
/// reload reflects byte-identical state (the durable-ghost-is-source-of-truth
/// model). Re-driving the in-flight `Add` after a process restart (re-scheduling
/// it) is the deferred follow-up; this verifies the *state* survives.
#[test]
fn construction_ghost_save_round_trip_mid_building_v3() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    server.spatial_mut().set_construction_build_time(world, 12);

    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into(),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );

    // Drive until the ghost is `Building` (mid-build: the `Add` is scheduled, not
    // yet applied).
    let building_add_apply_tick = |s: &factory_drone::SpatialSim| -> Option<factory_types::Ticks> {
        s.segment_spatial(segment_id)
            .and_then(|arc| match arc.lock().unwrap().ghosts().state(0) {
                Some(factory_drone::GhostState::Building { add_apply_tick, .. }) => {
                    Some(add_apply_tick)
                }
                _ => None,
            })
    };
    let mut snapped = false;
    for _ in 0..40 {
        server.force_tick();
        if let Some(add_apply_tick) = building_add_apply_tick(server.spatial()) {
            // Save the spatial state mid-Building and round-trip it.
            let bytes = server
                .spatial()
                .to_save_bytes(server.universe())
                .expect("mid-build spatial save");
            let (r_universe, r_spatial) =
                factory_drone::SpatialSim::from_save_bytes(&bytes).expect("reload");
            assert_eq!(
                r_spatial.state_hash(&r_universe),
                server.spatial().state_hash(server.universe()),
                "mid-build save round-trip is byte-identical"
            );
            // The Building ghost + its add_apply_tick + the build time survived.
            assert_eq!(
                building_add_apply_tick(&r_spatial),
                Some(add_apply_tick),
                "reloaded ghost is Building with the same add_apply_tick"
            );
            assert_eq!(
                r_spatial.construction().world_build_time(world),
                12,
                "reloaded build time preserved"
            );
            // The depot (with its pool bookkeeping) is durable state too.
            assert!(
                r_spatial.construction_depot(world).is_some(),
                "the depot survived the save"
            );
            assert_eq!(
                r_spatial.construction_depot(world),
                server.spatial().construction_depot(world),
                "reloaded construction depot preserved"
            );
            snapped = true;
            break;
        }
    }
    assert!(
        snapped,
        "the ghost reached Building and the mid-build snapshot round-tripped"
    );
}

/// Failure-path lockstep: a
/// born-config `Add` that applies with a per-op failure must tear the ghost
/// down on the server bridge (Part B) AND the client (handle-match)
/// *identically*. A success-only server teardown would keep the server
/// ghost while the client dropped it → an immediate spatial-hash desync.
/// Here the born-config op is an `AddEdge` connecting to a non-existent
/// router (a stale-ref per-op failure), so no entity is created — but the
/// ghost must vanish on all three peers and the per-world checksums stay
/// converged.
#[test]
fn construction_ghost_failed_add_tears_down_symmetrically_two_clients() {
    use factory_core::logistics::RouterPortSlot;
    use factory_core::logistics::router::RouterPortKind;
    use factory_core::world::RouterIdRef;
    use factory_core::world::mutation::{BeltEndpointRef, ConnectionTarget, PendingEdgeSpec};

    let world = WorldId(0);
    let (mut server, segment_id, _cfg) = setup_production_server();
    // Place a 1-drone depot so the placed ghost dispatches.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    for _ in 0..5 {
        server.force_tick();
    }
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Born-config Belt to a non-existent router → the Add applies with a
    // per-op failure (no entity created), exercising the failure teardown.
    let spec = ConstructionSpec::Belt(PendingEdgeSpec {
        from: BeltEndpointRef::Dangling,
        to: BeltEndpointRef::Connected(ConnectionTarget::Router {
            router: RouterIdRef::External {
                id: factory_types::RouterId::new(99),
                generation: factory_types::RouterGeneration::from_raw(0),
            },
            slot: RouterPortSlot::append(RouterPortKind::Priority),
        }),
        belt_length: 128,
        belt_speed: 1,
    });
    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        spec.into(),
        factory_spatial::GlobalPosition::at_origin(9, 9),
    );

    // Drive past the born-config Add's apply. The ghost must be gone on all peers
    // after the (failed) Add applies; checksums converge every tick (the same-tick
    // symmetric teardown is the point). The failure also surfaces an
    // observational `GhostBuildFailed { AddFailed }` to the embedder.
    let mut a_saw_build_failed = false;
    for i in 0..40 {
        let outs = server.force_tick();
        let a_outs = dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        if a_outs.iter().any(|o| {
            matches!(
                o,
                factory_client::ClientOutput::GhostBuildFailed {
                    reason: factory_drone::GhostBuildFailureReason::AddFailed,
                    ..
                }
            )
        }) {
            a_saw_build_failed = true;
        }
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));
    }
    assert!(
        a_saw_build_failed,
        "client A surfaced GhostBuildFailed(AddFailed) for the per-op-failed Add"
    );

    // No entity was built (the Add failed per-op) ...
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before,
        "failed Add must not create an entity"
    );
    // ... but the ghost is torn down everywhere (server + both clients),
    // and `building_ghosts` is cleared (the build queue is empty), so the
    // timer never re-fires.
    assert!(
        server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty(),
        "server ghost torn down after failed Add"
    );
    for (name, c) in [("A", &a), ("B", &b)] {
        assert!(
            c.spatial()
                .construction()
                .world_build_queue(world)
                .is_empty(),
            "client {name} ghost torn down after failed Add"
        );
    }
}

/// The client-origin lockstep bar. A **client** submits a
/// `PlaceGhost` (the wire path: request → server schedule → broadcast →
/// BOTH server + every client apply the placement at `apply_at_tick` via the
/// shared `apply_wire_ghost_batch`), the depot's construction drone builds
/// it, and the
/// born-config `Add` materializes the real entity. The per-world core + spatial
/// checksums must converge on EVERY tick across the server and BOTH clients —
/// including the non-originating client B, which never ran the request yet
/// applies the replicated placement in lockstep. This is the determinism proof
/// the whole slice exists for (the originator's eager-placeholder lifecycle is
/// covered by the single-client `ghost_client_wire` suite).
#[test]
fn client_origin_ghost_places_builds_and_converges_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Place a 1-drone depot (rides the clients' resync) so the ghost
    // dispatches once placed.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Client A submits a world-scoped ghost placement (built directly here; the
    // client request-API + eager placeholder path is the single-client suite).
    let request = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
            request,
        )),
    });
    // Broadcast the schedule to BOTH clients so each queues the placement for
    // lockstep apply at `apply_at_tick` (B is a recipient too — world-scoped).
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    assert_two_client_converge(&server, &a, &b, world, "after schedule");

    // Drive placement → apply → timer → born-config Add. Convergence on every
    // tick is the lockstep guarantee.
    let mut placed_seen = false;
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // While the ghost is in flight (Construction — a construction drone is
        // en route), it is replicated to BOTH clients. With a free drone the
        // ghost dispatches the same tick it is placed, so it never sits in the
        // build queue at a tick boundary; the in-flight pool is the live signal.
        // (The per-tick `assert_two_client_converge` already proves the ghost
        // row + flight + pool are byte-identical on every peer; this pins that a
        // build is actually running.)
        let in_flight = |s: &factory_drone::SpatialSim| -> u16 {
            s.construction()
                .world_depot(world)
                .map(|d| d.pool.in_flight)
                .unwrap_or(0)
        };
        if in_flight(server.spatial()) > 0 {
            placed_seen = true;
            assert_eq!(
                in_flight(a.spatial()),
                in_flight(server.spatial()),
                "client A drone in flight matches server while building (tick {i})"
            );
            assert_eq!(
                in_flight(b.spatial()),
                in_flight(server.spatial()),
                "non-originator client B drone in flight matches server (tick {i})"
            );
        }

        if server.universe().storage_count(segment_id).unwrap() > storage_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(placed_seen, "client-origin ghost was placed + replicated");
    assert!(
        built_tick.is_some(),
        "born-config Add never applied in window"
    );

    // The real entity appeared on the server and BOTH clients.
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before + 1
    );
    assert_eq!(
        a.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "client A built the entity"
    );
    assert_eq!(
        b.world(world).unwrap().storage_count(segment_id).unwrap(),
        storage_before + 1,
        "non-originator client B built the entity in lockstep"
    );
    // The ghost is torn down everywhere.
    assert!(
        server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty(),
        "server ghost torn down after the Add"
    );
    for (name, c) in [("A", &a), ("B", &b)] {
        assert!(
            c.spatial()
                .construction()
                .world_build_queue(world)
                .is_empty(),
            "client {name} ghost torn down after the Add"
        );
    }
}

/// A client places a ghost, then reconfigures it to a DIFFERENT
/// entity type (Storage → Router) before its build starts. Both clients apply
/// the configure at the identical tick, the reconfigured spec replicates to the
/// non-originator, and the build commits the CONFIGURED born-config `Add` (a
/// Router, not the placed Storage) on every peer. `world_state_hash` converges
/// every tick — the lockstep bar for a config-class op.
#[test]
fn client_origin_ghost_configure_builds_configured_spec_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // A depot with ZERO drones (rides the clients' resync): capacity is a
    // depot property, so the mid-stream wire `SetConstructionCapacity` below
    // needs a depot to retune (no depot ⇒ per-op `NoDepot` failure) — but
    // with zero drones nothing dispatches until that op lands.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 0);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();
    let router_before = server.universe().router_count(segment_id).unwrap();

    // (1) Place a Storage ghost (client A, world-scoped).
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);
    let configured = ConstructionSpec::Router(factory_core::world::mutation::RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 1,
        rr_output_count: 0,
    });
    // Reads ghost slot 0's replicated born-config target on any peer's
    // spatial sim (the bill is empty throughout this scenario).
    let spec_of = |s: &factory_drone::SpatialSim| -> Option<ConstructionSpec> {
        s.segment_spatial(segment_id).and_then(|arc| {
            arc.lock()
                .unwrap()
                .ghosts()
                .spec(0)
                .map(|g| g.target.clone())
        })
    };

    let mut configure_submitted = false;
    let mut replicated_seen = false;
    let mut capacity_submitted = false;
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // As soon as the ghost is placed (Intent, queued), submit the
        // reconfigure. No construction capacity is seeded yet (immediate
        // dispatch would otherwise flip the ghost to Construction +
        // lock out the configure), so the ghost stays Intent (configurable).
        let placed = !server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty();
        if placed && !configure_submitted {
            let cfg_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::ConfigureGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                    spec: Box::new(configured.clone().into()),
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cfg_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            configure_submitted = true;
        }

        // Once the configure has applied, the reconfigured spec is replicated to
        // every peer (server + originator A + non-originator B all read it).
        if configure_submitted
            && !replicated_seen
            && spec_of(server.spatial()).as_ref() == Some(&configured)
        {
            assert_eq!(
                spec_of(a.spatial()).as_ref(),
                Some(&configured),
                "originator A sees the reconfigured spec (tick {i})"
            );
            assert_eq!(
                spec_of(b.spatial()).as_ref(),
                Some(&configured),
                "non-originator B sees the reconfigured spec in lockstep (tick {i})"
            );
            replicated_seen = true;
        }

        // Now that the configure has landed (Intent), seed a construction drone
        // via a replicated op so the configured ghost dispatches + builds.
        if replicated_seen && !capacity_submitted {
            let cap_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 2,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::SetConstructionCapacity {
                    count: 1,
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cap_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            capacity_submitted = true;
        }

        if server.universe().router_count(segment_id).unwrap() > router_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        replicated_seen,
        "the reconfigured spec replicated to every peer before the build"
    );
    assert!(built_tick.is_some(), "the configured born-config Add built");

    // The build committed the CONFIGURED Router — not the placed Storage —
    // on the server and BOTH clients.
    for (name, rc, sc) in [
        (
            "server",
            server.universe().router_count(segment_id).unwrap(),
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().router_count(segment_id).unwrap(),
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().router_count(segment_id).unwrap(),
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(rc, router_before + 1, "{name} built the configured Router");
        assert_eq!(
            sc, storage_before,
            "{name} did NOT build the placed Storage"
        );
    }
}

/// Config-lockout (after arrival) — a client places a ghost, lets its
/// construction drone **arrive** (the flight flips `Returning`, the born-config
/// `Add` is committed), then tries to reconfigure it. A configure is
/// allowed *while the drone is `Outbound`* (see
/// [`client_origin_ghost_configure_while_outbound_builds_new_spec_two_clients`]),
/// so the lockout only bites once the flight arrives; the late configure applies
/// at `apply_at_tick ≥ arrival_tick + 2` and is locked out on every peer, so the
/// build commits the ORIGINAL placed spec. The decision is identical on server +
/// both clients (`world_state_hash` converges every tick) — the determinism bar.
#[test]
fn client_origin_ghost_configure_locked_out_after_flight_arrives_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Place a 1-drone depot (rides resync) so the placed ghost dispatches —
    // flipping it Intent → Construction, which is the lockout trigger.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();
    let router_before = server.universe().router_count(segment_id).unwrap();

    // Place a Storage ghost.
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);
    // The flight has ARRIVED when its row is `Construction` and the flight is
    // `Returning` (Outbound is still configurable — the lockout bites
    // only once the drone arrives + the born-config Add is committed).
    // The drone's arrival now flips the ghost `Construction → Building`
    // (the born-config `Add` is scheduled), so detect the arrived/committed state
    // via `Building` rather than a `Returning` flight (the ghost no longer carries
    // the flight ref once building). A `Building` ghost is `ConfigLocked`.
    let ghost_building = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| {
                matches!(
                    arc.lock().unwrap().ghosts().state(0),
                    Some(factory_drone::GhostState::Building { .. })
                )
            })
            .unwrap_or(false)
    };

    let mut configure_submitted = false;
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // The instant the flight arrives (Returning), submit a late reconfigure:
        // it applies at apply_at_tick ≥ arrival_tick + 2 ⇒ locked out on every peer.
        if ghost_building(server.spatial()) && !configure_submitted {
            // The replicated `Building` state is identical on every peer.
            assert!(ghost_building(a.spatial()), "A sees Building (tick {i})");
            assert!(ghost_building(b.spatial()), "B sees Building (tick {i})");
            let cfg_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::ConfigureGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                    spec: Box::new(
                        ConstructionSpec::Router(factory_core::world::mutation::RouterSpec {
                            priority_input_count: 1,
                            rr_input_count: 0,
                            priority_output_count: 1,
                            rr_output_count: 0,
                        })
                        .into(),
                    ),
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cfg_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            configure_submitted = true;
        }

        if server.universe().storage_count(segment_id).unwrap() > storage_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        configure_submitted,
        "the flight arrived + a late configure was sent"
    );
    assert!(built_tick.is_some(), "the original born-config Add built");

    // The lockout held: the ORIGINAL Storage built, the late Router configure
    // had no effect — on the server and BOTH clients.
    for (name, rc, sc) in [
        (
            "server",
            server.universe().router_count(segment_id).unwrap(),
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().router_count(segment_id).unwrap(),
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().router_count(segment_id).unwrap(),
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(sc, storage_before + 1, "{name} built the original Storage");
        assert_eq!(
            rc, router_before,
            "{name} did NOT build the locked-out Router"
        );
    }
}

/// Cross-batch — a client places a ghost and, **before that place
/// applies**, submits a `ConfigureGhost` referencing it by
/// `GhostIdRef::PendingInScheduled { handle }`. Both batches apply at the same
/// tick (handle-sorted: the place's lower handle records its `GhostIdMappings`
/// first, so the configure's resolver resolves the ref that same tick) on the
/// server AND both clients. The reconfigured Router builds (not the placed
/// Storage); `world_state_hash` converges every tick — the lockstep bar for the
/// cross-batch resolver.
#[test]
fn client_origin_ghost_cross_batch_configure_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Place a 1-drone depot (rides resync). The place + cross-batch configure
    // apply in the same pre-tick slot (configure resolves to the just-placed
    // Intent ghost), before that tick's dispatch flips it to Construction — so
    // the configure is honored, then the configured ghost builds.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();
    let router_before = server.universe().router_count(segment_id).unwrap();

    // Place batch (request 0). Read the server-allocated handle back from the
    // ghost scheduled broadcast so the configure batch can name it.
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    let place_handle = outs
        .iter()
        .find_map(|o| match o {
            ServerOutput::BroadcastAddonScheduled { payload, .. } => {
                match decode_addon_frame::<factory_drone::mutation::SpatialAddonScheduled>(payload)
                {
                    Ok(factory_drone::mutation::SpatialAddonScheduled::Ghost(s))
                        if s.request_id == 0 =>
                    {
                        Some(s.handle)
                    }
                    _ => None,
                }
            }
            _ => None,
        })
        .expect("place broadcast carries the server-allocated handle");
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    // Configure batch (request 1), SAME tick (before any force_tick), referencing
    // the still-pending place via PendingInScheduled. Same `apply_at_tick` as the
    // place ⇒ resolved same-tick via the handle-sorted incremental mappings.
    let configured = ConstructionSpec::Router(factory_core::world::mutation::RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 1,
        rr_output_count: 0,
    });
    let cfg_req = factory_drone::mutation::GhostMutationRequest {
        request_id: 1,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::ConfigureGhost {
            ghost: factory_drone::mutation::GhostIdRef::PendingInScheduled {
                handle: place_handle,
                op_index: 0,
            },
            spec: Box::new(configured.clone().into()),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
            cfg_req,
        )),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    assert_two_client_converge(&server, &a, &b, world, "after cross-batch schedule");

    let spec_of = |s: &factory_drone::SpatialSim| -> Option<ConstructionSpec> {
        s.segment_spatial(segment_id).and_then(|arc| {
            arc.lock()
                .unwrap()
                .ghosts()
                .spec(0)
                .map(|g| g.target.clone())
        })
    };
    let mut replicated_seen = false;
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // Once placed+configured, the resolved Router spec is replicated to every
        // peer (the cross-batch ref resolved identically on all three).
        if !replicated_seen && spec_of(server.spatial()).as_ref() == Some(&configured) {
            assert_eq!(
                spec_of(a.spatial()).as_ref(),
                Some(&configured),
                "A (tick {i})"
            );
            assert_eq!(
                spec_of(b.spatial()).as_ref(),
                Some(&configured),
                "B (tick {i})"
            );
            replicated_seen = true;
        }
        if server.universe().router_count(segment_id).unwrap() > router_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        replicated_seen,
        "the cross-batch-resolved Router spec replicated to every peer"
    );
    assert!(built_tick.is_some(), "the configured born-config Add built");
    for (name, rc, sc) in [
        (
            "server",
            server.universe().router_count(segment_id).unwrap(),
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().router_count(segment_id).unwrap(),
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().router_count(segment_id).unwrap(),
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(
            rc,
            router_before + 1,
            "{name} built the cross-batch-configured Router"
        );
        assert_eq!(
            sc, storage_before,
            "{name} did NOT build the placed Storage"
        );
    }
}

/// A client places a ghost, then cancels it (External ref) before
/// the build starts. Both clients apply the cancel at the identical tick, the
/// ghost is dropped on every peer (no entity built), and `world_state_hash`
/// converges every tick — the lockstep bar for the clean Intent cancel.
#[test]
fn client_origin_ghost_cancel_intent_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Place a ghost.
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);
    let mut cancel_submitted = false;
    let mut queue_was_nonempty = false;
    let mut queue_emptied_after_cancel = false;
    for i in 0..40 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        let placed = !server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty();
        if placed {
            queue_was_nonempty = true;
            if !cancel_submitted {
                let cancel_req = factory_drone::mutation::GhostMutationRequest {
                    request_id: 1,
                    world_id: world,
                    operations: vec![factory_drone::mutation::GhostOp::CancelGhost {
                        ghost: factory_drone::mutation::GhostIdRef::External {
                            id: g0,
                            generation: 0,
                        },
                    }],
                };
                let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                    client: handle_a,
                    tag: SPATIAL_ADDON_TAG,
                    payload: encode_addon_frame(
                        &factory_drone::mutation::SpatialAddonRequest::Ghost(cancel_req),
                    ),
                });
                dispatch_to_client(&mut server, &o, handle_a, &mut a);
                dispatch_to_client(&mut server, &o, handle_b, &mut b);
                cancel_submitted = true;
            }
        } else if cancel_submitted {
            queue_emptied_after_cancel = true;
        }
    }
    assert!(queue_was_nonempty, "the ghost was placed");
    assert!(
        queue_emptied_after_cancel,
        "the cancel dropped the ghost from the build queue"
    );
    // No entity ever built (cancelled before the timer fired), on the server +
    // BOTH clients; the build queue is empty everywhere.
    for (name, c) in [("A", &a), ("B", &b)] {
        assert!(
            c.spatial()
                .construction()
                .world_build_queue(world)
                .is_empty(),
            "client {name} ghost cancelled + gone"
        );
    }
    assert!(
        server
            .spatial()
            .construction()
            .world_build_queue(world)
            .is_empty()
    );
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before,
        "no entity built — the ghost was cancelled"
    );
}

/// A client places a ghost, lets its construction drone
/// dispatch (`Construction`, flight `Outbound`), then cancels it **mid-flight**.
/// The cancel applies while the flight is still en route (`apply_at_tick ≤
/// arrival_tick + 1`) and **turns the drone around** on every peer (the
/// Option C recall): the ghost row + build-queue entry drop at the cancel,
/// but the flight flips `Returning` with `return_tick = cancel_tick +
/// (cancel_tick − dispatch_tick)` (retracing the distance covered) and the
/// pool slot frees only at that landing — NOT instantly. No entity is ever
/// built. `world_state_hash` converges every tick — the lockstep bar for the
/// recall.
#[test]
fn client_origin_ghost_cancel_while_outbound_recalls_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Place a 1-drone depot (rides resync) so the placed ghost dispatches.
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();

    // Place a Storage ghost (client A).
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);
    let in_flight = |s: &factory_drone::SpatialSim| -> u16 {
        s.construction()
            .world_depot(world)
            .map(|d| d.pool.in_flight)
            .unwrap_or(0)
    };
    let is_constructing = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .and_then(|arc| arc.lock().unwrap().ghosts().state(0))
            .is_some_and(|st| matches!(st, factory_drone::GhostState::Construction { .. }))
    };

    // The ghost row is gone once the cancel applies (Option C drops it at the
    // cancel even though the turned-around flight is still aloft).
    let ghost_gone = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .map(|arc| arc.lock().unwrap().ghosts().active_count() == 0)
            .unwrap_or(true)
    };

    let mut cancel_submitted = false;
    let mut cancel_applied = false;
    let mut drone_was_out = false;
    let mut freed_after_cancel = false;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // The instant the drone is dispatched (Construction, Outbound), submit the
        // cancel: it applies a few ticks later, still mid-flight ⇒ turn-around.
        if is_constructing(server.spatial()) && !cancel_submitted {
            assert!(
                is_constructing(a.spatial()) && is_constructing(b.spatial()),
                "every peer sees the Construction ghost (tick {i})"
            );
            drone_was_out = true;
            let cancel_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::CancelGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cancel_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            cancel_submitted = true;
        }

        // Option C: at the cancel's apply tick the ghost row drops but the
        // pool must NOT free yet — the flight flipped `Returning` and lands
        // back at the depot at `cancel_tick + (cancel_tick − dispatch_tick)`.
        if cancel_submitted && !cancel_applied && ghost_gone(server.spatial()) {
            cancel_applied = true;
            for (name, s) in [
                ("server", server.spatial()),
                ("A", a.spatial()),
                ("B", b.spatial()),
            ] {
                assert_eq!(
                    in_flight(s),
                    1,
                    "{name}: the pool frees at the turn-around landing, not at \
                     the cancel apply (tick {i})"
                );
            }
        }

        // Once the turned-around flight lands the pool frees (in_flight back
        // to 0) and stays free (the ghost is gone, so nothing re-dispatches).
        if cancel_submitted && in_flight(server.spatial()) == 0 {
            freed_after_cancel = true;
        }
    }
    assert!(drone_was_out, "the drone was dispatched (Outbound)");
    assert!(cancel_applied, "the cancel applied (ghost row dropped)");
    assert!(
        freed_after_cancel,
        "the turned-around flight landed and freed the pool drone"
    );

    // No entity built (recalled before arrival) on the server + BOTH clients; the
    // pool is free, no flight, no queued ghost — everywhere.
    assert_eq!(
        server.universe().storage_count(segment_id).unwrap(),
        storage_before,
        "no entity built — the drone was recalled"
    );
    for (name, c) in [("A", &a), ("B", &b)] {
        assert_eq!(
            c.world(world).unwrap().storage_count(segment_id).unwrap(),
            storage_before,
            "client {name}: no entity built"
        );
    }
    for (name, s) in [
        ("server", server.spatial()),
        ("A", a.spatial()),
        ("B", b.spatial()),
    ] {
        assert_eq!(in_flight(s), 0, "{name}: pool freed");
        assert_eq!(
            s.construction()
                .world_construction_flights(world)
                .active_count(),
            0,
            "{name}: flight dropped"
        );
        assert!(
            s.construction().world_build_queue(world).is_empty(),
            "{name}: no queued ghost"
        );
    }
}

/// A client places a Storage ghost, lets its construction
/// drone dispatch (`Construction`, flight `Outbound`), then reconfigures it to a
/// Router **mid-flight**. The configure applies while the drone is still en route
/// (`apply_at_tick ≤ arrival_tick + 1`) and rewrites the spec the arrival commit
/// reads, so the drone builds the **Router** (not the placed Storage) on every
/// peer. `world_state_hash` converges every tick — the lockstep bar for
/// configure-while-Outbound.
#[test]
fn client_origin_ghost_configure_while_outbound_builds_new_spec_two_clients() {
    let world = WorldId(0);
    let (mut server, segment_id, cfg) = setup_production_server();
    // Place a 1-drone depot so the placed ghost dispatches immediately (the
    // configure then lands while the flight is Outbound).
    place_zero_cost_depot(server.spatial_mut(), world, segment_id, 1);
    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_two_client_converge(&server, &a, &b, world, "baseline");
    let storage_before = server.universe().storage_count(segment_id).unwrap();
    let router_before = server.universe().router_count(segment_id).unwrap();

    // Place a Storage ghost.
    let place = factory_drone::mutation::GhostMutationRequest {
        request_id: 0,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::PlaceGhost {
            spec: Box::new(ConstructionSpec::Storage(StorageSpec::new(50, cfg)).into()),
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(7, 7),
        }],
    };
    let outs = server.process(factory_server::ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(place)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    let g0 = factory_drone::GhostId::from_segment(segment_id, 0);
    let configured = ConstructionSpec::Router(factory_core::world::mutation::RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 1,
        rr_output_count: 0,
    });
    let is_constructing = |s: &factory_drone::SpatialSim| -> bool {
        s.segment_spatial(segment_id)
            .and_then(|arc| arc.lock().unwrap().ghosts().state(0))
            .is_some_and(|st| matches!(st, factory_drone::GhostState::Construction { .. }))
    };

    let mut configure_submitted = false;
    let mut built_tick = None;
    for i in 0..60 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_two_client_converge(&server, &a, &b, world, &format!("tick {i}"));

        // The instant the drone is dispatched (Outbound), submit the reconfigure:
        // it applies mid-flight ⇒ rewrites the spec the arrival commit reads.
        if is_constructing(server.spatial()) && !configure_submitted {
            assert!(
                is_constructing(a.spatial()) && is_constructing(b.spatial()),
                "every peer sees the Construction ghost (tick {i})"
            );
            let cfg_req = factory_drone::mutation::GhostMutationRequest {
                request_id: 1,
                world_id: world,
                operations: vec![factory_drone::mutation::GhostOp::ConfigureGhost {
                    ghost: factory_drone::mutation::GhostIdRef::External {
                        id: g0,
                        generation: 0,
                    },
                    spec: Box::new(configured.clone().into()),
                }],
            };
            let o = server.process(factory_server::ServerInput::ClientAddonMutation {
                client: handle_a,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(
                    cfg_req,
                )),
            });
            dispatch_to_client(&mut server, &o, handle_a, &mut a);
            dispatch_to_client(&mut server, &o, handle_b, &mut b);
            configure_submitted = true;
        }

        if server.universe().router_count(segment_id).unwrap() > router_before
            && built_tick.is_none()
        {
            built_tick = Some(i);
        }
    }
    assert!(
        configure_submitted,
        "the drone dispatched + a configure was sent"
    );
    assert!(
        built_tick.is_some(),
        "the reconfigured born-config Add built"
    );

    // The build committed the CONFIGURED Router — not the placed Storage — on the
    // server and BOTH clients.
    for (name, rc, sc) in [
        (
            "server",
            server.universe().router_count(segment_id).unwrap(),
            server.universe().storage_count(segment_id).unwrap(),
        ),
        (
            "A",
            a.world(world).unwrap().router_count(segment_id).unwrap(),
            a.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
        (
            "B",
            b.world(world).unwrap().router_count(segment_id).unwrap(),
            b.world(world).unwrap().storage_count(segment_id).unwrap(),
        ),
    ] {
        assert_eq!(
            rc,
            router_before + 1,
            "{name} built the reconfigured Router"
        );
        assert_eq!(
            sc, storage_before,
            "{name} did NOT build the placed Storage"
        );
    }
}

// =============================================================================
// construction materials over the real wire
// =============================================================================

/// The construction-material vertical slice over the production wire (the
/// two-position enqueue lockstep oracle in its real shape): a bill-carrying
/// ghost dispatches, its pickup is bounced by a wire-scheduled slot retype
/// (server `post_core` material step + abort react ⊕ each client's post-run
/// construction ingest — the `DispatchAborted` arm), the ghost falls back to
/// `Intent` and re-dispatches after the fix, a client **late-joins mid-flight
/// with the kit aboard** (the flight's material routing rehydrates from the
/// resync bundle), and a client-origin wire cancel deposits the full bill
/// back. Core + spatial per-world checksums converge on every tick for every
/// connected client.
fn assert_material_client_converged(
    server: &DedicatedServer,
    client: &NetworkedClient,
    world: WorldId,
    label: &str,
) {
    // Per-world core + spatial checksums — the production desync oracle
    // (`ServerTick.world_checksums` ⊕ `SpatialTick.spatial_world_checksums`).
    // The combined `state_hash` is deliberately NOT asserted here: this
    // deployment carries a drone network, whose scheduler-internal state is
    // server-only by design (mirrors gate the scheduler off), so the
    // combined fold — a parity/save oracle — never matches server ⇄ mirror.
    assert_eq!(
        server.universe().world_state_hash(world),
        client.universe().world_state_hash(world),
        "{label}: core world_state_hash diverged"
    );
    assert_eq!(
        server.spatial().world_state_hash(server.universe(), world),
        client.spatial().world_state_hash(client.universe(), world),
        "{label}: spatial world_state_hash diverged"
    );
    assert_eq!(
        server.spatial().construction().world_build_queue(world),
        client.spatial().construction().world_build_queue(world),
        "{label}: build queue diverged"
    );
}

#[test]
fn construction_material_bounce_recovery_and_late_join_over_wire() {
    const IRON: u16 = 101;
    const COPPER: u16 = 102;
    const BOGUS: u16 = 999;
    let world = WorldId(0);
    let (mut server, segment_id, _cfg) = setup_production_server();

    // Material station (typed demand slots, restock demand suppressed via
    // min_batch > headroom) + stock, installed through the server's owned
    // SpatialSim BEFORE any client joins — it rides every resync snapshot.
    let station = {
        let (u, s) = server.universe_and_spatial_both_mut();
        let net = s.add_drone_network();
        let mut batch = factory_core::world::mutation::SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(factory_core::world::mutation::SlotBankSpec {
            config: factory_core::port::SlotBankConfig::new(
                vec![
                    factory_core::port::SlotConfig::demand(IRON, 200).with_min_batch_size(200),
                    factory_core::port::SlotConfig::demand(COPPER, 200).with_min_batch_size(200),
                ],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: factory_spatial::GlobalPosition::at_origin(0, 0),
                network_id: net,
                local_drones: factory_spatial::DroneModeConfig::default(),
                global_drones: factory_spatial::DroneModeConfig::default(),
            },
        });
        batch.slot_add_items(pending, factory_types::SlotId(0), 20);
        batch.slot_add_items(pending, factory_types::SlotId(1), 20);
        let result = s
            .commit_segment_batch_paired(u, segment_id, batch)
            .unwrap()
            .unwrap();
        let local = result.added_slot_banks[0].as_ref().unwrap().0;
        factory_types::SlotBankRef::new(segment_id, local)
    };
    let station_generation = server
        .universe()
        .segment_arc(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(station.local.idx())
        .unwrap()
        .raw();

    // A zero-cost 10-tick-travel depot LINKED to the material station.
    server
        .spatial_mut()
        .set_construction_transport_cost(world, zero_energy_ten_tick_transport_cost());
    assert!(server.spatial_mut().place_construction_depot(
        world,
        factory_drone::ConstructionDepot {
            segment: segment_id,
            coords: factory_spatial::GlobalPosition::at_origin(0, 0),
            pool: factory_drone::ConstructionDronePool {
                total: 1,
                in_flight: 0,
            },
            power_buffer: factory_types::PowerBufferId::NONE,
            power_buffer_generation: factory_types::PowerBufferGeneration::ZERO,
            material_station: station,
            material_station_generation: station_generation,
        },
    ));

    let handle_a = ClientHandle(1);
    let handle_b = ClientHandle(2);
    let mut a = join_client_via_snapshot(&mut server, handle_a, segment_id);
    let mut b = join_client_via_snapshot(&mut server, handle_b, segment_id);
    assert_material_client_converged(&server, &a, world, "baseline (A)");
    assert_material_client_converged(&server, &b, world, "baseline (B)");

    let slot_items = |u: &Universe, slot: usize| -> u16 {
        u.segment_arc(segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .port_state()
            .slot_banks()
            .slot_bank(station.local)
            .map(|s| s.item_count_unchecked(slot))
            .unwrap_or(0)
    };

    // Schedule the bounce-inducing retype over the wire (server-origin
    // scheduled op — broadcast + applied at the identical pre-tick slot on
    // every peer). A scheduled op with `apply_at_tick = A` lands in the
    // pre-tick slot of the call processing tick `A - 1` (the G5
    // `current == arrival` convention), so the aim is: dispatch at
    // `A - 2` ⇒ the pickup (dispatch + 1, at the wave head of the `A - 1`
    // call) runs just after the retype's pre-tick apply — the one-boundary
    // reserve→pickup window the bounce machinery covers.
    let (_h, outs) = server
        .schedule_server_mutation(
            world,
            segment_id,
            vec![SegmentOp::SetSlotItemType {
                bank: factory_core::world::SlotBankIdRef::existing(
                    station.local,
                    factory_types::SlotBankGeneration::ZERO,
                ),
                slot: factory_types::SlotId(0),
                item_type: Some(BOGUS),
            }],
            0,
        )
        .expect("retype schedules");
    let retype_apply = outs
        .iter()
        .find_map(|o| match o {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                Some(scheduled.apply_at_tick)
            }
            _ => None,
        })
        .expect("scheduled broadcast carries the apply tick");
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    while server.universe().current_tick() < retype_apply - 2 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_material_client_converged(&server, &a, world, "pre-dispatch (A)");
        assert_material_client_converged(&server, &b, world, "pre-dispatch (B)");
    }
    server.spatial_mut().request_ghost_placement(
        world,
        segment_id,
        factory_drone::GhostSpec::with_materials(
            ConstructionSpec::FluidNode,
            vec![(IRON, 4), (COPPER, 2)],
        ),
        factory_spatial::GlobalPosition::at_origin(7, 7),
    );
    let ghost = factory_drone::GhostId::from_segment(segment_id, 0);
    // Dispatch tick (= retype_apply - 2): reserve + pickup enqueue post-wave.
    let outs = server.force_tick();
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    assert_material_client_converged(&server, &a, world, "dispatch tick (A)");
    assert_material_client_converged(&server, &b, world, "dispatch tick (B)");
    assert_eq!(
        server
            .spatial()
            .construction_depot(world)
            .unwrap()
            .pool
            .in_flight,
        1,
        "dispatched"
    );

    // Pickup tick: the retype applied pre-tick, the IRON pickup bounces, the
    // abort react fires and DispatchAborted rides this tick's events into
    // both clients' construction ingest.
    let outs = server.force_tick();
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    assert_material_client_converged(&server, &a, world, "pickup-bounce tick (A)");
    assert_material_client_converged(&server, &b, world, "pickup-bounce tick (B)");
    assert_eq!(
        server.spatial().construction().world_build_queue(world),
        &[ghost],
        "the ghost fell back to Intent + the queue on the server"
    );
    for (name, c) in [("A", &a), ("B", &b)] {
        assert_eq!(
            c.spatial().construction().world_build_queue(world),
            &[ghost],
            "client {name} replayed the Intent fallback"
        );
    }
    assert_eq!(
        slot_items(server.universe(), 0),
        20,
        "IRON never left (its pickup bounced)"
    );
    assert_eq!(
        slot_items(server.universe(), 1),
        18,
        "COPPER debited at pickup (the surviving line) — it flies home"
    );

    // The debited line's deposit-back lands at the abort's return tick
    // (pickup + 1 — the drone barely left).
    let outs = server.force_tick();
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    assert_material_client_converged(&server, &a, world, "deposit-back tick (A)");
    assert_material_client_converged(&server, &b, world, "deposit-back tick (B)");
    assert_eq!(
        slot_items(server.universe(), 1),
        20,
        "COPPER deposited back on the abort"
    );

    // Fix the slot over the wire; after it applies the decider re-dispatches
    // (the drone lands from its aborted trip first).
    let (_h2, outs) = server
        .schedule_server_mutation(
            world,
            segment_id,
            vec![SegmentOp::SetSlotItemType {
                bank: factory_core::world::SlotBankIdRef::existing(
                    station.local,
                    factory_types::SlotBankGeneration::ZERO,
                ),
                slot: factory_types::SlotId(0),
                item_type: Some(IRON),
            }],
            0,
        )
        .expect("fix schedules");
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);

    // Drive until the re-dispatched flight has its kit aboard (pickup done:
    // the stock dropped by the 4+2 kit).
    let mut kit_aboard_at = None;
    for i in 0..20 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        assert_material_client_converged(&server, &a, world, &format!("re-dispatch {i} (A)"));
        assert_material_client_converged(&server, &b, world, &format!("re-dispatch {i} (B)"));
        if slot_items(server.universe(), 0) == 16 && slot_items(server.universe(), 1) == 18 {
            kit_aboard_at = Some(i);
            break;
        }
    }
    assert!(
        kit_aboard_at.is_some(),
        "the re-dispatched pickup never debited"
    );

    // Late-join client C mid-flight, kit aboard: the flight row (incl. the
    // material routing lines) + the depot link rehydrate from the resync
    // bundle byte-identically.
    let handle_c = ClientHandle(3);
    let mut c = join_client_via_snapshot(&mut server, handle_c, segment_id);
    assert_material_client_converged(&server, &c, world, "late-join baseline");

    // Client-origin wire cancel: the recall's aboard-gate deposits the full
    // bill back at the return tick, replicated to A, B, and the late-joiner.
    let ghost_generation = server
        .spatial()
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .ghosts()
        .generation(ghost.sequence)
        .unwrap();
    let cancel = factory_drone::mutation::GhostMutationRequest {
        request_id: 9,
        world_id: world,
        operations: vec![factory_drone::mutation::GhostOp::CancelGhost {
            ghost: factory_drone::mutation::GhostIdRef::External {
                id: ghost,
                generation: ghost_generation,
            },
        }],
    };
    let outs = server.process(ServerInput::ClientAddonMutation {
        client: handle_a,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRequest::Ghost(cancel)),
    });
    dispatch_to_client(&mut server, &outs, handle_a, &mut a);
    dispatch_to_client(&mut server, &outs, handle_b, &mut b);
    dispatch_to_client(&mut server, &outs, handle_c, &mut c);

    // Drive until the deposit-backs land (stock fully restored) — checksums
    // converge on every tick for all three clients.
    let mut restored_at = None;
    for i in 0..40 {
        let outs = server.force_tick();
        dispatch_to_client(&mut server, &outs, handle_a, &mut a);
        dispatch_to_client(&mut server, &outs, handle_b, &mut b);
        dispatch_to_client(&mut server, &outs, handle_c, &mut c);
        assert_material_client_converged(&server, &a, world, &format!("cancel {i} (A)"));
        assert_material_client_converged(&server, &b, world, &format!("cancel {i} (B)"));
        assert_material_client_converged(&server, &c, world, &format!("cancel {i} (late-joiner)"));
        if slot_items(server.universe(), 0) == 20 && slot_items(server.universe(), 1) == 20 {
            restored_at = Some(i);
            break;
        }
    }
    assert!(
        restored_at.is_some(),
        "the cancelled kit never deposited back"
    );
    for (name, client) in [("A", &a), ("B", &b), ("C", &c)] {
        assert_eq!(
            slot_items(client.host().universe(), 0),
            20,
            "client {name} restored IRON"
        );
        assert_eq!(
            slot_items(client.host().universe(), 1),
            20,
            "client {name} restored COPPER"
        );
        assert!(
            client
                .spatial()
                .construction()
                .world_build_queue(world)
                .is_empty(),
            "client {name}: the cancelled ghost is gone"
        );
    }
}

// =============================================================================
// spatial-tier universe ops (drone-network / transport-cost
// registry lifecycle) ride the server-origin scheduled lane. These exercise
// the wire vehicle (`SpatialAddonScheduled::Universe`) + the full lifecycle:
// schedule → broadcast → deterministic apply on both peers, connect-time /
// full-resync replay, in-process cancel, and the schedule-time validation.
// =============================================================================

#[cfg(test)]
mod spatial_universe_ops_tests {
    use super::*;
    use factory_drone::TransportCostConfig;
    use factory_drone::mutation::SpatialUniverseOp;
    use factory_server::ScheduleError;
    use factory_types::{DroneNetworkId, TransportCostConfigId};

    /// A distinct (non-default) transport-cost config so replaces are visible.
    fn distinct_config(marker: factory_types::Ticks) -> TransportCostConfig {
        TransportCostConfig {
            local_static_ticks: marker,
            ..Default::default()
        }
    }

    /// Route one batch of server outputs to a single client, applying the arms
    /// this family touches: the boot handshake (welcome + per-world subscribe),
    /// the per-tick pair (tick + addon tick, with ack forwarding), the resync
    /// stream, the tag-0 addon scheduled broadcast (the spatial-universe
    /// vehicle), and the cancel broadcast. Everything else is ignored.
    fn su_dispatch(
        server: &mut DedicatedServer,
        outs: &[ServerOutput],
        handle: ClientHandle,
        client: &mut NetworkedClient,
    ) {
        for out in outs {
            match out {
                ServerOutput::SendWelcome {
                    client: c,
                    assigned_worlds,
                    initial_tick,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWelcome {
                        assigned_worlds: assigned_worlds.clone(),
                        initial_tick: *initial_tick,
                    });
                }
                ServerOutput::SendWorldSubscribed { client: c, ack } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
                }
                ServerOutput::SendTick {
                    client: c,
                    tick,
                    segment_mutations_applied,
                    world_mutations_applied,
                    world_checksums,
                    ..
                } if *c == handle => {
                    let cos = client.process(ClientInput::ReceiveTick {
                        tick: *tick,
                        segment_mutations_applied: segment_mutations_applied.clone(),
                        world_mutations_applied: world_mutations_applied.clone(),
                        world_checksums: world_checksums.clone(),
                    });
                    for co in &cos {
                        if let ClientOutput::SendTickAck { tick } = co {
                            server.process(ServerInput::ClientTickAck {
                                client: handle,
                                tick: *tick,
                            });
                        }
                    }
                }
                ServerOutput::SendAddonTick {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonTick {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveUniverseContext {
                        context: context.clone(),
                    });
                }
                ServerOutput::SendAddonUniverseCtx {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonUniverseContext {
                        tag: *tag,
                        payload: (**payload).clone(),
                    });
                }
                ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSnapshot {
                        bundle: bundle.clone(),
                    });
                }
                ServerOutput::SendAddonWorldSnapshot {
                    client: c,
                    tag,
                    world,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonWorldSnapshot {
                        tag: *tag,
                        world: *world,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::ResyncComplete {
                    client: c,
                    at_tick,
                    worlds,
                    assigned_worlds,
                    kind,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveResyncComplete {
                        at_tick: *at_tick,
                        worlds: worlds.clone(),
                        assigned_worlds: assigned_worlds.clone(),
                        kind: *kind,
                    });
                }
                // The spatial-universe wire vehicle (tag-0 addon frame).
                ServerOutput::BroadcastAddonScheduled {
                    recipients,
                    tag,
                    payload,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveAddonScheduled {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveCancelled(cancelled.clone()));
                }
                _ => {}
            }
        }
    }

    /// Boot a full-subscription client (world A, `world_subset: None`) against a
    /// server whose spatial already holds a boot drone network. Returns a
    /// rehydrated, healthy client at the server's current tick.
    fn boot_full_sub_client(
        server: &mut DedicatedServer,
        handle: ClientHandle,
        world: WorldId,
    ) -> NetworkedClient {
        let mut client = NetworkedClient::new();
        let connect = register_client(server, handle, &[world]);
        su_dispatch(server, &connect, handle, &mut client);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        su_dispatch(server, &resync, handle, &mut client);
        server.process(ServerInput::ClientTickAck {
            client: handle,
            tick: server.current_tick(),
        });
        client
    }

    /// Force one server tick and deliver its outputs (ack forwarded).
    fn advance(server: &mut DedicatedServer, handle: ClientHandle, client: &mut NetworkedClient) {
        let outs = server.force_tick();
        su_dispatch(server, &outs, handle, client);
    }

    /// End-to-end lifecycle parity + read-after-apply mints under full
    /// subscription: each op is composed under the read-after-apply discipline
    /// (a network can only name an already-applied config), lands at
    /// `apply_at_tick` on both peers, and every peer's drone-network /
    /// transport-cost state converges. The per-world `state_hash` stays equal
    /// throughout (segment traffic in lockstep; the universe-tier spatial ops
    /// don't perturb it — drone-network state is in no hash).
    #[test]
    fn lifecycle_parity_and_read_after_apply_mints() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        // Boot fixture: one drone network (id 0) + default config (id 0).
        server.spatial_mut().add_drone_network();

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);

        // Baseline: the boot network + config replicated through the context.
        assert_eq!(client.spatial().drone_network_count(), 1);
        assert_eq!(client.spatial().transport_cost_registry().len(), 1);

        let hash_eq = |s: &DedicatedServer, c: &NetworkedClient| {
            assert_eq!(
                c.universe().world_state_hash(world),
                s.universe().world_state_hash(world),
                "per-world state_hash diverged",
            );
        };

        // Phase 1: AddTransportCostConfig → mints config id 1 (read-after-apply).
        let cfg1 = distinct_config(111);
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddTransportCostConfig {
                    config: cfg1.clone(),
                },
                1,
            )
            .expect("schedule AddTransportCostConfig");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().transport_cost_registry().len(), 2);
        assert_eq!(client.spatial().transport_cost_registry().len(), 2);
        assert_eq!(
            client
                .spatial()
                .transport_cost_registry()
                .try_get(TransportCostConfigId(1)),
            Some(&cfg1),
        );
        hash_eq(&server, &client);

        // Phase 2: AddDroneNetwork{config 1} → mints network id 1 (now that
        // config 1 exists on the server — the read-after-apply discipline).
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddDroneNetwork {
                    transport_cost_config_id: TransportCostConfigId(1),
                },
                1,
            )
            .expect("schedule AddDroneNetwork");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().drone_network_count(), 2);
        assert_eq!(client.spatial().drone_network_count(), 2);
        // Read-after-apply mint parity: same id, same fresh generation, same
        // config link on both peers.
        assert_eq!(
            server.spatial().drone_network_config_id(DroneNetworkId(1)),
            Some(TransportCostConfigId(1)),
        );
        assert_eq!(
            client.spatial().drone_network_config_id(DroneNetworkId(1)),
            server.spatial().drone_network_config_id(DroneNetworkId(1)),
        );
        assert_eq!(
            client.spatial().drone_network_generations(),
            server.spatial().drone_network_generations(),
        );
        hash_eq(&server, &client);

        // Phase 3: SetTransportCostConfig{id 0} → replaces the default config 0.
        let cfg0b = distinct_config(222);
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::SetTransportCostConfig {
                    id: TransportCostConfigId(0),
                    config: cfg0b.clone(),
                },
                1,
            )
            .expect("schedule SetTransportCostConfig");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(
            server
                .spatial()
                .transport_cost_registry()
                .try_get(TransportCostConfigId(0)),
            Some(&cfg0b),
        );
        assert_eq!(
            client
                .spatial()
                .transport_cost_registry()
                .try_get(TransportCostConfigId(0)),
            Some(&cfg0b),
        );
        hash_eq(&server, &client);

        // Phase 4: SetDroneNetworkTransportCostConfig{network 1, gen 0, config 0}
        // → switches network 1 from config 1 to config 0 (through the wire-ABA
        // generation gate).
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                    network_id: DroneNetworkId(1),
                    generation: 0,
                    config_id: TransportCostConfigId(0),
                },
                1,
            )
            .expect("schedule SetDroneNetworkTransportCostConfig");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(
            server.spatial().drone_network_config_id(DroneNetworkId(1)),
            Some(TransportCostConfigId(0)),
        );
        assert_eq!(
            client.spatial().drone_network_config_id(DroneNetworkId(1)),
            Some(TransportCostConfigId(0)),
        );
        hash_eq(&server, &client);
    }

    /// A late-joiner connecting while a spatial-universe op is in flight
    /// receives it via the connect-time replay and applies it at the same tick
    /// as the server (the registry converges).
    #[test]
    fn late_join_replay_applies_at_same_tick() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        server.spatial_mut().add_drone_network();

        // Schedule an op BEFORE the client connects — a large delay keeps it
        // pending across the connect + a few ticks.
        let cfg1 = distinct_config(333);
        let (_h, sched_out) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddTransportCostConfig {
                    config: cfg1.clone(),
                },
                6,
            )
            .expect("schedule");
        // No client yet — nothing to dispatch. Advance a couple of ticks so the
        // op is genuinely mid-window at connect.
        assert!(matches!(
            sched_out.as_slice(),
            [ServerOutput::BroadcastAddonScheduled { recipients, .. }] if recipients.is_empty()
        ));
        for _ in 0..2 {
            let _ = server.force_tick();
        }

        // Now connect: the connect-time replay ships the pending op.
        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);
        // Not yet applied on either peer.
        assert_eq!(server.spatial().transport_cost_registry().len(), 1);
        assert_eq!(client.spatial().transport_cost_registry().len(), 1);

        // Run past the apply tick; both peers apply once and converge.
        for _ in 0..8 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().transport_cost_registry().len(), 2);
        assert_eq!(client.spatial().transport_cost_registry().len(), 2);
        assert_eq!(
            client
                .spatial()
                .transport_cost_registry()
                .try_get(TransportCostConfigId(1)),
            Some(&cfg1),
        );
    }

    /// Drive the real client into a full resync (`awaiting_resync = true`) via
    /// the documented checksum-mismatch trigger — a `ReceiveTick` with a
    /// deliberately-wrong `world_checksums` entry. Mirrors the module's
    /// `force_full_resync` (not visible from this module).
    fn force_full_resync(client: &mut NetworkedClient, world: WorldId) {
        let real = client
            .universe()
            .world_state_hash(world)
            .expect("subscribed world has a local hash");
        let next_tick = client.universe().current_tick() + 1;
        let outs = client.process(ClientInput::ReceiveTick {
            tick: next_tick,
            segment_mutations_applied: Arc::from(Vec::new()),
            world_mutations_applied: Arc::from(Vec::new()),
            world_checksums: Arc::from(vec![(world, real ^ 0xDEAD_BEEF)]),
        });
        assert!(
            outs.iter().any(|o| matches!(
                o,
                ClientOutput::RequestResync {
                    world_subset: None,
                    ..
                }
            )),
            "bogus checksum must trigger a full RequestResync, got {outs:?}",
        );
    }

    /// Full-resync straddle (the spatial sibling of the universe-tier
    /// clear-then-rebuild): an op pending (not yet applied) at
    /// snapshot time is cleared then rebuilt from the full-resync replay and
    /// applies exactly once — handle-dedupe prevents a double-apply. The client
    /// must be in AwaitingResync so the reshipped broadcast is *buffered* and
    /// re-drained after the clear (a Running client would apply-then-clear).
    #[test]
    fn full_resync_straddle_applies_once() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        server.spatial_mut().add_drone_network();

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);

        // Schedule with a delay that keeps it pending across the resync, and
        // ingest it into the client's retained queue while Running.
        let cfg1 = distinct_config(444);
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddTransportCostConfig {
                    config: cfg1.clone(),
                },
                6,
            )
            .expect("schedule");
        su_dispatch(&mut server, &o, handle, &mut client);
        // Advance a couple of ticks (still pending: apply_at_tick 6).
        for _ in 0..2 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(client.spatial().transport_cost_registry().len(), 1);

        // Client enters a full resync; the pending op (apply_at_tick 6 >
        // at_tick) rides the reshipped BroadcastAddonScheduled, is buffered
        // during AwaitingResync, and is re-drained after the retained-queue
        // clear.
        force_full_resync(&mut client, world);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        su_dispatch(&mut server, &resync, handle, &mut client);

        // Run past the apply tick: applied exactly once on both peers (len grows
        // by exactly 1 — a double-apply would push it to 3, and being cleared
        // without a rebuild would leave it at 1).
        for _ in 0..8 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().transport_cost_registry().len(), 2);
        assert_eq!(
            client.spatial().transport_cost_registry().len(),
            2,
            "op applied exactly once across the full resync (no double-apply, no drop)",
        );
        assert_eq!(
            client
                .spatial()
                .transport_cost_registry()
                .try_get(TransportCostConfigId(1)),
            Some(&cfg1),
        );
    }

    /// An in-process `cancel_scheduled` before the apply tick drops the op on
    /// both peers — it never applies.
    #[test]
    fn in_process_cancel_before_apply() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        server.spatial_mut().add_drone_network();

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);

        // Schedule with a comfortable window, then cancel before it applies.
        let (mut_handle, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddTransportCostConfig {
                    config: distinct_config(555),
                },
                6,
            )
            .expect("schedule");
        su_dispatch(&mut server, &o, handle, &mut client);
        // Advance one tick, then cancel.
        advance(&mut server, handle, &mut client);
        let cancel_out = server
            .cancel_scheduled(mut_handle)
            .expect("cancel before apply");
        su_dispatch(&mut server, &cancel_out, handle, &mut client);

        // Run past where it would have applied: it never does, on either peer.
        for _ in 0..8 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(
            server.spatial().transport_cost_registry().len(),
            1,
            "cancelled op did not apply on the server",
        );
        assert_eq!(
            client.spatial().transport_cost_registry().len(),
            1,
            "cancelled op did not apply on the client",
        );
    }

    /// An in-process cancel landing AFTER a full resync has cleared and
    /// rebuilt the client's scheduled queue still kills the rebuilt entry on
    /// both peers — the cancel-composes-with-rebuild case (the sibling family's
    /// historical in-window cancel-leak shape). The rebuilt entry must not
    /// outlive the cancel just because it re-entered the queue via the
    /// resync replay.
    #[test]
    fn cancel_after_full_resync_rebuild_kills_rebuilt_entry() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        server.spatial_mut().add_drone_network();

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);

        // Pending op with a wide window (survives the resync + the cancel).
        let (mut_handle, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddTransportCostConfig {
                    config: distinct_config(666),
                },
                10,
            )
            .expect("schedule");
        su_dispatch(&mut server, &o, handle, &mut client);
        advance(&mut server, handle, &mut client);

        // Full resync: the client clears its scheduled queue and rebuilds it
        // from the server's pending replay — the op is now a REBUILT entry.
        force_full_resync(&mut client, world);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        su_dispatch(&mut server, &resync, handle, &mut client);
        advance(&mut server, handle, &mut client);

        // Cancel AFTER the rebuild, still inside the window.
        let cancel_out = server
            .cancel_scheduled(mut_handle)
            .expect("cancel the rebuilt entry before apply");
        su_dispatch(&mut server, &cancel_out, handle, &mut client);

        // Run well past the would-be apply tick: the rebuilt entry never
        // applies on either peer.
        for _ in 0..12 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(
            server.spatial().transport_cost_registry().len(),
            1,
            "cancelled rebuilt op did not apply on the server",
        );
        assert_eq!(
            client.spatial().transport_cost_registry().len(),
            1,
            "cancelled rebuilt op did not apply on the client (no rebuilt-entry leak)",
        );
    }

    /// Schedule-time validation (best-effort UX): out-of-bounds config ids and
    /// missing / stale network refs surface a typed `ScheduleError` instead of a
    /// silently-dead op.
    #[test]
    fn schedule_validation_rejects_invalid() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        // Boot: network 0 + config 0.
        server.spatial_mut().add_drone_network();

        // Out-of-bounds config on SetTransportCostConfig.
        let err = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::SetTransportCostConfig {
                    id: TransportCostConfigId(9),
                    config: TransportCostConfig::default(),
                },
                1,
            )
            .expect_err("OOB config id rejected");
        assert!(matches!(
            err,
            ScheduleError::InvalidTransportCostConfig { id } if id == TransportCostConfigId(9)
        ));

        // Out-of-bounds config on AddDroneNetwork.
        let err = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddDroneNetwork {
                    transport_cost_config_id: TransportCostConfigId(9),
                },
                1,
            )
            .expect_err("OOB network config id rejected");
        assert!(matches!(
            err,
            ScheduleError::InvalidTransportCostConfig { .. }
        ));

        // Stale generation on the network ref.
        let err = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                    network_id: DroneNetworkId(0),
                    generation: 7,
                    config_id: TransportCostConfigId(0),
                },
                1,
            )
            .expect_err("stale generation rejected");
        assert!(matches!(
            err,
            ScheduleError::StaleDroneNetworkRef { network_id, generation }
                if network_id == DroneNetworkId(0) && generation == 7
        ));

        // Missing network id.
        let err = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                    network_id: DroneNetworkId(5),
                    generation: 0,
                    config_id: TransportCostConfigId(0),
                },
                1,
            )
            .expect_err("missing network rejected");
        assert!(matches!(err, ScheduleError::StaleDroneNetworkRef { .. }));

        // Stale generation on RemoveDroneNetwork.
        let err = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::RemoveDroneNetwork {
                    network_id: DroneNetworkId(0),
                    generation: 7,
                },
                1,
            )
            .expect_err("stale-generation Remove rejected");
        assert!(matches!(err, ScheduleError::StaleDroneNetworkRef { .. }));
    }

    /// Remove wire-path lifecycle: `RemoveDroneNetwork` replicates to a
    /// full-subscription client (both peers drop the network at the same tick,
    /// per-world hash stays equal), and a subsequent `AddDroneNetwork` re-mints
    /// the freed id with a bumped generation identically on both peers.
    #[test]
    fn remove_drone_network_lifecycle_parity_and_remint() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        // Boot fixture: two drone networks (ids 0, 1) + default configs.
        server.spatial_mut().add_drone_network();
        server.spatial_mut().add_drone_network();

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);
        assert_eq!(client.spatial().drone_network_count(), 2);

        let hash_eq = |s: &DedicatedServer, c: &NetworkedClient| {
            assert_eq!(
                c.universe().world_state_hash(world),
                s.universe().world_state_hash(world),
                "per-world state_hash diverged",
            );
        };

        // Remove network 1 (generation 0).
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::RemoveDroneNetwork {
                    network_id: DroneNetworkId(1),
                    generation: 0,
                },
                1,
            )
            .expect("schedule RemoveDroneNetwork");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().drone_network_count(), 1);
        assert_eq!(
            client.spatial().drone_network_count(),
            1,
            "the network dropped on the mirror at the replicated tick",
        );
        assert_eq!(
            client.spatial().drone_network_config_id(DroneNetworkId(1)),
            None
        );
        hash_eq(&server, &client);

        // Re-add: the freed id 1 is re-minted with a bumped generation on BOTH
        // peers (read-after-apply — nothing on the wire).
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddDroneNetwork {
                    transport_cost_config_id: TransportCostConfigId(0),
                },
                1,
            )
            .expect("schedule AddDroneNetwork");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(server.spatial().drone_network_count(), 2);
        assert_eq!(client.spatial().drone_network_count(), 2);
        assert_eq!(
            client.spatial().drone_network_generations(),
            server.spatial().drone_network_generations(),
            "the reused slot's bumped generation matches on both peers",
        );
        assert_eq!(
            server.spatial().drone_network_generations().get(1).copied(),
            Some(1),
            "network 1's generation bumped to 1 on re-mint",
        );
        hash_eq(&server, &client);
    }

    /// The free-list-faithful install regression at the wire
    /// level: remove the MIDDLE network of {0,1,2}, replicate, then force
    /// a Full resync on the (pre-capacity) running client. After the resync
    /// reinstall a subsequent `AddDroneNetwork` must mint the same reused id on
    /// both peers — the in-place install would leave the mirror without the
    /// interior hole and mint a different id (a silent desync — networks are in
    /// no hash).
    #[test]
    fn remove_then_full_resync_preserves_mint_parity() {
        let (mut server, _seg, _cfg) = setup_production_server_with_floor(3);
        let world = WorldId(0);
        for _ in 0..3 {
            server.spatial_mut().add_drone_network();
        }

        let handle = ClientHandle(1);
        let mut client = boot_full_sub_client(&mut server, handle, world);
        assert_eq!(client.spatial().drone_network_count(), 3);

        // Remove the middle network → interior hole at id 1 on both peers.
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::RemoveDroneNetwork {
                    network_id: DroneNetworkId(1),
                    generation: 0,
                },
                1,
            )
            .expect("schedule RemoveDroneNetwork");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(client.spatial().drone_network_count(), 2);

        // Force a Full resync: the client (capacity 3, interior hole at 1)
        // reinstalls its drone networks from the server context.
        force_full_resync(&mut client, world);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        su_dispatch(&mut server, &resync, handle, &mut client);
        server.process(ServerInput::ClientTickAck {
            client: handle,
            tick: server.current_tick(),
        });
        assert_eq!(client.spatial().drone_network_count(), 2);

        // Re-add: both peers must mint the reused interior id 1 with the same
        // bumped generation (the free-list-faithful install kept the hole).
        let (_h, o) = server
            .schedule_server_spatial_universe_mutation(
                SpatialUniverseOp::AddDroneNetwork {
                    transport_cost_config_id: TransportCostConfigId(0),
                },
                1,
            )
            .expect("schedule AddDroneNetwork");
        su_dispatch(&mut server, &o, handle, &mut client);
        for _ in 0..5 {
            advance(&mut server, handle, &mut client);
        }
        assert_eq!(
            server.spatial().drone_network_config_id(DroneNetworkId(1)),
            Some(TransportCostConfigId(0)),
            "server re-minted the reused interior id 1",
        );
        assert_eq!(
            client.spatial().drone_network_config_id(DroneNetworkId(1)),
            server.spatial().drone_network_config_id(DroneNetworkId(1)),
            "the mirror minted the SAME id after the free-list-faithful resync install",
        );
        assert_eq!(
            client.spatial().drone_network_generations(),
            server.spatial().drone_network_generations(),
        );
    }
}

/// Server-origin scheduling lane for the spatial-**segment** family
/// (`SpatialSegmentOp::{SetStationDroneCount, SetStationPowerSource}`): the
/// `schedule_server_spatial_segment_mutation` sibling of the client
/// (`handle_client_spatial_mutation_impl`) lane. Rides the identical
/// wire/queue/broadcast pipeline (`request_id: 0`, `origin: Server`,
/// `originator: None`) so a server-origin op replicates, resyncs, and
/// wire-cancel-drops exactly like its universe-tier and segment-tier siblings.
mod server_origin_spatial_segment_tests {
    use super::*;
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_drone::DroneCountChange;
    use factory_drone::mutation::{SpatialSegmentOp, StationWireRef};
    use factory_protocol::CancelScheduledMutation;
    use factory_server::ScheduleError;
    use factory_spatial::{DroneModeConfig, GlobalPosition, TransportSeed};
    use factory_types::{DroneNetworkId, PowerNodeRef, SlotBankId, TransportMode};

    const ITEM_A: factory_types::ItemType = 1;

    /// A server carrying a single supplier station (2 local drones) on a
    /// source→storage segment, plus a boot drone network. The station is
    /// committed through the spatial-paired path so its drone reservoir lives
    /// in the segment's `SegmentSpatialState` (covered by the spatial
    /// `state_hash`). Mirrors `spatial_mutation_wire::setup`, but returns a
    /// `DedicatedServer` for the resync-driven client harness below.
    struct StationServer {
        server: DedicatedServer,
        segment_id: SegmentId,
        station_local: SlotBankId,
        station_generation: u16,
    }

    fn setup_station_server(min_apply_latency: factory_types::Ticks) -> StationServer {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let power_node =
            PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
        let _network = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10_000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world);

        let mut server = DedicatedServer::with_min_apply_latency(universe, min_apply_latency);
        server.spatial_mut().add_drone_network();
        // Install the segment through the spatial-paired seam so its
        // `SegmentSpatialState` exists before the station batch commits.
        let segment_id = {
            let (universe, spatial) = server.universe_and_spatial_both_mut();
            spatial.add_segment(universe, world, segment).unwrap()
        };
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM_A, 100, true)],
                SlotLimitConfigId(0),
            ),
            seed: TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        {
            let (universe, spatial) = server.universe_and_spatial_both_mut();
            spatial
                .commit_segment_batch_paired(universe, segment_id, batch)
                .expect("commit succeeded")
                .expect("no failures");
        }
        let station_local = SlotBankId::new(0);
        let station_generation = {
            let arc = server
                .universe()
                .segment_arc(segment_id)
                .expect("segment present");
            let seg = arc.lock().expect("segment lock");
            seg.port_state()
                .slot_banks()
                .generation(station_local.idx())
                .expect("station id in range")
                .raw()
        };

        StationServer {
            server,
            segment_id,
            station_local,
            station_generation,
        }
    }

    /// Reads a station's available local-drone count off a spatial mirror
    /// (server or client) — the observable the station-config apply mutates.
    fn local_drones(spatial: &factory_drone::SpatialSim, seg: SegmentId, local: SlotBankId) -> u16 {
        spatial
            .segment_spatial(seg)
            .expect("segment spatial present")
            .lock()
            .expect("spatial lock")
            .station_index()
            .available_drones_for_mode(local, TransportMode::Local)
    }

    /// The per-world spatial `world_state_hash` is the production
    /// server↔client desync oracle (shipped on `SpatialTick.spatial_world_checksums`).
    /// It folds per-segment `SegmentSpatialState` (including the station drone
    /// reservoir this op mutates) and excludes the scheduler-internal,
    /// universe-scoped state that legitimately differs between a
    /// scheduler-running server and a mirror client — so it is the right
    /// per-tick lockstep oracle here (the global save-blob `state_hash` is not).
    fn assert_hash_eq(s: &DedicatedServer, c: &NetworkedClient, label: &str) {
        let world = WorldId(0);
        assert_eq!(
            c.spatial().world_state_hash(c.universe(), world),
            s.spatial().world_state_hash(s.universe(), world),
            "spatial world_state_hash diverged at {label}",
        );
    }

    /// Route one batch of server outputs to a single resync-driven client,
    /// applying the arms this family touches: the boot handshake, the resync
    /// stream, the per-tick pair (tick + addon tick, with ack forwarding), the
    /// tag-0 addon scheduled broadcast (the spatial-segment vehicle), and the
    /// cancel broadcast. Mirrors `spatial_universe_ops_tests::su_dispatch`.
    fn dispatch(
        server: &mut DedicatedServer,
        outs: &[ServerOutput],
        handle: ClientHandle,
        client: &mut NetworkedClient,
    ) {
        for out in outs {
            match out {
                ServerOutput::SendWelcome {
                    client: c,
                    assigned_worlds,
                    initial_tick,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWelcome {
                        assigned_worlds: assigned_worlds.clone(),
                        initial_tick: *initial_tick,
                    });
                }
                ServerOutput::SendWorldSubscribed { client: c, ack } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSubscribed(ack.clone()));
                }
                ServerOutput::SendTick {
                    client: c,
                    tick,
                    segment_mutations_applied,
                    world_mutations_applied,
                    world_checksums,
                    ..
                } if *c == handle => {
                    let cos = client.process(ClientInput::ReceiveTick {
                        tick: *tick,
                        segment_mutations_applied: segment_mutations_applied.clone(),
                        world_mutations_applied: world_mutations_applied.clone(),
                        world_checksums: world_checksums.clone(),
                    });
                    for co in &cos {
                        if let ClientOutput::SendTickAck { tick } = co {
                            server.process(ServerInput::ClientTickAck {
                                client: handle,
                                tick: *tick,
                            });
                        }
                    }
                }
                ServerOutput::SendAddonTick {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonTick {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::SendUniverseContext { client: c, context } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveUniverseContext {
                        context: context.clone(),
                    });
                }
                ServerOutput::SendAddonUniverseCtx {
                    client: c,
                    tag,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonUniverseContext {
                        tag: *tag,
                        payload: (**payload).clone(),
                    });
                }
                ServerOutput::SendWorldSnapshot { client: c, bundle } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveWorldSnapshot {
                        bundle: bundle.clone(),
                    });
                }
                ServerOutput::SendAddonWorldSnapshot {
                    client: c,
                    tag,
                    world,
                    payload,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveAddonWorldSnapshot {
                        tag: *tag,
                        world: *world,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::ResyncComplete {
                    client: c,
                    at_tick,
                    worlds,
                    assigned_worlds,
                    kind,
                } if *c == handle => {
                    let _ = client.process(ClientInput::ReceiveResyncComplete {
                        at_tick: *at_tick,
                        worlds: worlds.clone(),
                        assigned_worlds: assigned_worlds.clone(),
                        kind: *kind,
                    });
                }
                ServerOutput::BroadcastAddonScheduled {
                    recipients,
                    tag,
                    payload,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveAddonScheduled {
                        tag: *tag,
                        payload: payload.clone(),
                    });
                }
                ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled,
                } if recipients.contains(&handle) => {
                    let _ = client.process(ClientInput::ReceiveCancelled(cancelled.clone()));
                }
                _ => {}
            }
        }
    }

    /// Boot a resync-driven full-subscription client against `server` at its
    /// current tick. The station + drone network + any pending spatial-segment
    /// entry replicate through the resync bundle.
    fn boot(server: &mut DedicatedServer, handle: ClientHandle, world: WorldId) -> NetworkedClient {
        let mut client = NetworkedClient::new();
        let connect = register_client(server, handle, &[world]);
        dispatch(server, &connect, handle, &mut client);
        let resync = server.process(ServerInput::ClientRequestResync {
            client: handle,
            at_tick: server.current_tick(),
            local_checksum: None,
            world_subset: None,
        });
        dispatch(server, &resync, handle, &mut client);
        server.process(ServerInput::ClientTickAck {
            client: handle,
            tick: server.current_tick(),
        });
        client
    }

    /// Force one server tick and deliver its outputs (ack forwarded).
    fn advance(server: &mut DedicatedServer, handle: ClientHandle, client: &mut NetworkedClient) {
        let outs = server.force_tick();
        dispatch(server, &outs, handle, client);
    }

    fn set_drone_count_op(server: &StationServer, add: u16) -> SpatialSegmentOp {
        SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: server.station_local,
                generation: server.station_generation,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(add),
        }
    }

    /// Test 1 — Lockstep wire: a server-origin `SetStationDroneCount`
    /// schedules, broadcasts, and applies at `apply_at_tick` on the server AND
    /// a networked client; per-tick spatial `state_hash` parity holds through
    /// the apply. Non-vacuous: if the op failed to reach or apply on the
    /// client, the drone-count divergence perturbs the spatial hash (and the
    /// explicit count assertions fail).
    #[test]
    fn server_origin_set_station_drone_count_lockstep_wire() {
        let mut s = setup_station_server(3);
        let world = WorldId(0);
        let handle = ClientHandle(1);
        let mut client = boot(&mut s.server, handle, world);

        assert_eq!(
            local_drones(s.server.spatial(), s.segment_id, s.station_local),
            2
        );
        assert_eq!(
            local_drones(client.spatial(), s.segment_id, s.station_local),
            2
        );
        assert_hash_eq(&s.server, &client, "post-boot baseline");

        let (_h, outputs) = s
            .server
            .schedule_server_spatial_segment_mutation(
                s.segment_id,
                vec![set_drone_count_op(&s, 3)],
                3,
            )
            .expect("server-origin schedule");
        dispatch(&mut s.server, &outputs, handle, &mut client);
        assert_eq!(s.server.pending_spatial_segment_mutations_count(), 1);

        // apply_at_tick = 0 + 3; advance past it. Per-tick hash parity is the
        // standing lockstep invariant through the schedule→apply window.
        for i in 0..5 {
            advance(&mut s.server, handle, &mut client);
            assert_hash_eq(&s.server, &client, &format!("tick {}", i + 1));
        }

        assert_eq!(
            local_drones(s.server.spatial(), s.segment_id, s.station_local),
            5,
            "server applied Add(3) on top of 2",
        );
        assert_eq!(
            local_drones(client.spatial(), s.segment_id, s.station_local),
            5,
            "client applied the server-origin op in lockstep",
        );
        assert_eq!(s.server.pending_spatial_segment_mutations_count(), 0);
    }

    /// Test 3 — Schedule-time rejection: an unknown segment yields
    /// `ScheduleError::SegmentNotFound` with no queued entry and no broadcast.
    #[test]
    fn server_origin_unknown_segment_rejects_no_queue() {
        let mut s = setup_station_server(3);
        let bogus = SegmentId::new(4242, 0);
        let result = s.server.schedule_server_spatial_segment_mutation(
            bogus,
            vec![set_drone_count_op(&s, 3)],
            3,
        );
        match result {
            Err(ScheduleError::SegmentNotFound { segment }) => assert_eq!(segment, bogus),
            other => panic!("expected SegmentNotFound, got {other:?}"),
        }
        assert_eq!(
            s.server.pending_spatial_segment_mutations_count(),
            0,
            "a rejected schedule mints no pending entry (and returns no broadcast)",
        );
    }

    /// Test 4 — Resync replay: a server-origin op pending across a full resync
    /// reships through the `SpatialWorldBundle` and applies exactly once on the
    /// resynced client at the original `apply_at_tick`. Non-vacuous: the
    /// schedule broadcast is deliberately never delivered live — the resync
    /// bundle reship is the client's ONLY path to the op.
    #[test]
    fn server_origin_pending_across_full_resync_applies_once() {
        let mut s = setup_station_server(3);
        let world = WorldId(0);

        let (_h, _outputs) = s
            .server
            .schedule_server_spatial_segment_mutation(
                s.segment_id,
                vec![set_drone_count_op(&s, 3)],
                3,
            )
            .expect("server-origin schedule");
        assert_eq!(s.server.pending_spatial_segment_mutations_count(), 1);

        // Boot AFTER scheduling. The live broadcast is never dispatched to the
        // client; the pending entry rides the resync bundle into
        // `scheduled_spatial`.
        let handle = ClientHandle(1);
        let mut client = boot(&mut s.server, handle, world);
        {
            let bk = client.requests_for_test();
            let queued: usize = bk.scheduled_spatial.values().map(|v| v.len()).sum();
            assert_eq!(
                queued, 1,
                "the resync bundle rehydrated the pending server-origin op",
            );
        }

        for i in 0..5 {
            advance(&mut s.server, handle, &mut client);
            assert_hash_eq(&s.server, &client, &format!("tick {}", i + 1));
        }

        assert_eq!(
            local_drones(s.server.spatial(), s.segment_id, s.station_local),
            5
        );
        assert_eq!(
            local_drones(client.spatial(), s.segment_id, s.station_local),
            5,
            "resynced client applied the reshipped op exactly once (2 + 3)",
        );
        assert_eq!(s.server.pending_spatial_segment_mutations_count(), 0);
    }

    /// Test 5 — Wire-cancel drop: a client's `ClientCancelScheduledMutation` on
    /// a server-origin (originator: `None`) handle is dropped — the entry
    /// survives and the `unauthorized_cancel_count` diagnostic bumps — while an
    /// in-process `cancel_scheduled` succeeds.
    #[test]
    fn server_origin_wire_cancel_dropped_inprocess_cancel_succeeds() {
        let mut s = setup_station_server(3);
        let handle = ClientHandle(1);
        // A registered client to originate the (unauthorized) wire cancel.
        let _ = register_client(&mut s.server, handle, &[WorldId(0)]);

        let (sched_handle, _outputs) = s
            .server
            .schedule_server_spatial_segment_mutation(
                s.segment_id,
                vec![set_drone_count_op(&s, 3)],
                3,
            )
            .expect("server-origin schedule");
        assert_eq!(s.server.pending_spatial_segment_mutations_count(), 1);
        let before = s.server.unauthorized_cancel_count();

        let cancel_outputs = s
            .server
            .process(ServerInput::ClientCancelScheduledMutation {
                client: handle,
                cancel: CancelScheduledMutation {
                    handle: sched_handle,
                },
            });
        assert!(
            !cancel_outputs
                .iter()
                .any(|o| matches!(o, ServerOutput::BroadcastCancelled { .. })),
            "a wire cancel on a server-origin handle must not broadcast a cancel",
        );
        assert_eq!(
            s.server.unauthorized_cancel_count(),
            before + 1,
            "the dropped wire cancel bumps the diagnostic counter",
        );
        assert_eq!(
            s.server.pending_spatial_segment_mutations_count(),
            1,
            "the server-origin entry survives a client wire cancel",
        );

        let outputs = s
            .server
            .cancel_scheduled(sched_handle)
            .expect("in-process cancel");
        assert!(
            outputs.iter().any(|o| matches!(
                o,
                ServerOutput::BroadcastCancelled { cancelled, .. } if cancelled.handle == sched_handle
            )),
            "in-process cancel broadcasts the terminal Cancelled",
        );
        assert_eq!(
            s.server.pending_spatial_segment_mutations_count(),
            0,
            "in-process cancel drained the entry",
        );
    }
}
