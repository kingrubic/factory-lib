//! Synchronous state machine for factory simulation.
//!
//! This crate provides `FactorySubsystem`, a pure synchronous API for running
//! factory simulation ticks. It is transport-agnostic - networking is handled
//! by the embedding application.
//!
//! # Usage
//!
//! ```ignore
//! let mut subsystem = FactorySubsystem::new(world);
//!
//! // Client connects (your networking layer handles this)
//! let outputs = subsystem.process(FactoryInput::AssignClient {
//!     client: ClientHandle(1),
//!     segments: vec![SegmentId::new(0, 0)],
//! });
//!
//! // Client sends mutation
//! let outputs = subsystem.process(FactoryInput::ClientMutation {
//!     client: ClientHandle(1),
//!     request: MutationRequest { .. },
//! });
//!
//! // Game loop
//! let outputs = subsystem.try_tick(); // or force_tick()
//! for output in outputs {
//!     match output {
//!         FactoryOutput::SendTick { client, .. } => { /* send via your network */ }
//!         FactoryOutput::TickCompleted { tick } => { /* tick completed */ }
//!         _ => {}
//!     }
//! }
//! ```

use std::collections::{BTreeMap, HashMap};

use factory_core::world::{CommitResult, ItemLossReport, MutationError, World, WorldSnapshot};
use factory_protocol::DroneFlightSchedule;
use factory_protocol::mutation::{
    AppliedMutation, CommitMode, IdMappings, MutationErrorKind, MutationOp, MutationRejected,
    MutationRequest, MutationScheduled, OperationFailureInfo,
};
use factory_types::{SegmentId, Ticks};
use tracing::{debug, info, warn};

/// Unique identifier for a connected client.
///
/// Game assigns these - factory subsystem doesn't care how clients are identified
/// by the transport layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientHandle(pub u64);

/// Input events processed by the factory subsystem.
#[derive(Debug, Clone)]
pub enum FactoryInput {
    /// Client acknowledged a tick.
    ClientTickAck { client: ClientHandle, tick: Ticks },
    /// Client disconnected.
    ClientDisconnected { client: ClientHandle },
    /// Assign segments to a client.
    AssignClient {
        client: ClientHandle,
        segments: Vec<SegmentId>,
    },
    /// Client requests a mutation on a segment.
    ClientMutation {
        client: ClientHandle,
        request: MutationRequest,
    },
}

/// Output events produced by the factory subsystem.
#[derive(Debug, Clone)]
pub enum FactoryOutput {
    /// Send tick data to a client.
    SendTick {
        client: ClientHandle,
        tick: Ticks,
        incoming_flights: Vec<DroneFlightSchedule>,
        mutations_applied: Vec<AppliedMutation>,
        game_state_delta: Option<Vec<u8>>,
    },
    /// Send welcome message to a newly assigned client.
    SendWelcome {
        client: ClientHandle,
        assigned_segments: Vec<SegmentId>,
        initial_tick: Ticks,
    },
    /// Broadcast a scheduled mutation to all clients.
    BroadcastMutationScheduled(MutationScheduled),
    /// Send a full world snapshot to a client (initial sync or resync).
    SendWorldSnapshot {
        client: ClientHandle,
        snapshot: Box<WorldSnapshot>,
        /// Mutations scheduled but not yet applied. Client queues these
        /// for future application at their `apply_at_tick`.
        pending_mutations: Vec<MutationScheduled>,
    },
    /// Reject a mutation request (sent only to originating client).
    RejectMutation {
        client: ClientHandle,
        rejection: MutationRejected,
    },
    /// Disconnect a client (drift timeout exceeded).
    DisconnectClient {
        client: ClientHandle,
        reason: String,
    },
    /// A tick has completed.
    TickCompleted { tick: Ticks },
}

/// Drift detection sync state for a connected client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientSyncState {
    /// Client is keeping up (drift ≤ DRIFT_WARNING_THRESHOLD).
    Healthy,
    /// Client is falling behind (drift > DRIFT_WARNING_THRESHOLD).
    /// Logged as a warning but no action taken yet.
    Drifting,
    /// Client has fallen too far behind (drift > DRIFT_RESYNC_THRESHOLD).
    /// Server will send a world snapshot to resync.
    NeedsResync,
    /// Resync snapshot has been sent, waiting for client to ack.
    AwaitingResync,
}

/// Internal state for a connected client.
struct ClientState {
    /// Segments this client is responsible for.
    assigned_segments: Vec<SegmentId>,
    /// Last tick this client acknowledged.
    acked_tick: Ticks,
    /// Drift detection sync state.
    sync_state: ClientSyncState,
    /// Tick at which a resync snapshot was sent (for timeout tracking).
    resync_sent_at: Option<Ticks>,
}

/// A mutation that has been accepted and is waiting to be applied.
struct ScheduledMutation {
    request_id: u64,
    segment_id: SegmentId,
    operations: Vec<MutationOp>,
    operation_metadata: Vec<Option<Vec<u8>>>,
    accepted_at_tick: Ticks,
    apply_at_tick: Ticks,
    commit_mode: CommitMode,
}

/// Default apply delay: apply on the very next tick.
const DEFAULT_APPLY_DELAY: Ticks = 1;

/// Drift > this threshold transitions to `Drifting` (warning logged).
const DRIFT_WARNING_THRESHOLD: Ticks = 30;

/// Drift > this threshold transitions to `NeedsResync` (snapshot sent).
///
/// # u16 generation sidecar precondition (#76)
///
/// The per-entity generation sidecars used for wire-ABA validation are
/// `u16`. ABA correctness requires that no client's view can be stale
/// enough for the generation field to wrap past the server's current
/// value. Concretely:
///
/// ```text
/// DRIFT_RESYNC_THRESHOLD × max_per_slot_reuse_per_tick < u16::MAX / 2 (= 32767)
/// ```
///
/// At the current value `300`, this allows up to ~109 reuses of the
/// same slot per tick before the precondition breaks — wildly above any
/// realistic factory-sim workload.
///
/// **If you raise `DRIFT_RESYNC_THRESHOLD`, re-check this math.** If
/// the product ever approaches `u16::MAX / 2`, widen the sidecar fields
/// (currently `Segment::fluid_network_generations: Vec<u16>`) to
/// `u32` — and the matching wire types
/// (`factory_protocol::WireFluidNetworkRef::generation`) with them —
/// *before* bumping the threshold.
const DRIFT_RESYNC_THRESHOLD: Ticks = 300;

/// Ticks to wait for resync ack before disconnecting.
const RESYNC_TIMEOUT: Ticks = 600;

/// Synchronous factory simulation state machine.
///
/// This is the authoritative simulation subsystem. It manages the `World` and
/// coordinates tick advancement with connected clients via lockstep synchronization.
///
/// Mutations flow: client request → validate → schedule → broadcast scheduled →
/// apply at `apply_at_tick` → include `AppliedMutation` in `SendTick`.
pub struct FactorySubsystem {
    /// The simulation world (authoritative state).
    world: World,
    /// Connected clients and their state.
    clients: HashMap<ClientHandle, ClientState>,
    /// Mutations queued for future application, keyed by apply tick.
    pending_mutations: BTreeMap<Ticks, Vec<ScheduledMutation>>,
    /// Game-configurable delay function. Returns the number of ticks to delay
    /// before applying a mutation. Default: 1 (apply next tick).
    apply_delay_fn: Box<dyn Fn(&MutationRequest) -> Ticks>,
}

impl FactorySubsystem {
    /// Creates a new subsystem with the given world.
    pub fn new(world: World) -> Self {
        Self {
            world,
            clients: HashMap::new(),
            pending_mutations: BTreeMap::new(),
            apply_delay_fn: Box::new(|_| DEFAULT_APPLY_DELAY),
        }
    }

    /// Creates an empty subsystem with a new world.
    pub fn empty() -> Self {
        Self::new(World::new())
    }

    /// Sets the apply delay function for mutations.
    ///
    /// The function receives the mutation request and returns the number of ticks
    /// to delay before applying. Default is 1 (apply on the next tick).
    /// Use this to implement construction delays based on building type, size, etc.
    pub fn set_apply_delay(&mut self, f: impl Fn(&MutationRequest) -> Ticks + 'static) {
        self.apply_delay_fn = Box::new(f);
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.world.current_tick()
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: FactoryInput) -> Vec<FactoryOutput> {
        match input {
            FactoryInput::ClientTickAck { client, tick } => {
                self.handle_tick_ack(client, tick);
                vec![]
            }
            FactoryInput::ClientDisconnected { client } => {
                self.clients.remove(&client);
                info!("Client {:?} disconnected", client);
                vec![]
            }
            FactoryInput::AssignClient { client, segments } => {
                self.handle_assign_client(client, segments)
            }
            FactoryInput::ClientMutation { client, request } => {
                self.handle_client_mutation(client, request)
            }
        }
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    pub fn try_tick(&mut self) -> Vec<FactoryOutput> {
        if !self.all_clients_ready() {
            debug!(
                "Waiting for client acks before tick {}",
                self.current_tick() + 1
            );
            return vec![];
        }
        self.execute_tick()
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    ///
    /// Use this for single-player mode or when clients are considered optional.
    pub fn force_tick(&mut self) -> Vec<FactoryOutput> {
        self.execute_tick()
    }

    /// Returns whether all clients have acknowledged the current tick.
    ///
    /// Returns `true` if there are no clients (allows single-player mode).
    ///
    /// Clients in `AwaitingResync` state are excluded from the check: a resync snapshot
    /// has already been sent, so the server should not stall waiting for their acks.
    pub fn all_clients_ready(&self) -> bool {
        let current = self.current_tick();
        self.clients
            .values()
            .all(|c| c.sync_state == ClientSyncState::AwaitingResync || c.acked_tick >= current)
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    /// Returns the segments assigned to a client.
    pub fn client_segments(&self, client: ClientHandle) -> Option<&[SegmentId]> {
        self.clients
            .get(&client)
            .map(|c| c.assigned_segments.as_slice())
    }

    /// Returns an iterator over all client handles.
    pub fn clients(&self) -> impl Iterator<Item = ClientHandle> + '_ {
        self.clients.keys().copied()
    }

    /// Returns the number of mutations pending application.
    pub fn pending_mutation_count(&self) -> usize {
        self.pending_mutations.values().map(|v| v.len()).sum()
    }

    /// Returns the sync state of a client.
    pub fn client_sync_state(&self, client: ClientHandle) -> Option<ClientSyncState> {
        self.clients.get(&client).map(|c| c.sync_state)
    }

    /// Returns the last acked tick for a client.
    pub fn client_acked_tick(&self, client: ClientHandle) -> Option<Ticks> {
        self.clients.get(&client).map(|c| c.acked_tick)
    }

    // =========================================================================
    // Private Implementation
    // =========================================================================

    fn handle_tick_ack(&mut self, client: ClientHandle, tick: Ticks) {
        let current = self.current_tick();
        if let Some(state) = self.clients.get_mut(&client) {
            if tick > state.acked_tick && tick <= current {
                state.acked_tick = tick;
                debug!("Client {:?} acked tick {}", client, tick);

                // If awaiting resync, receiving any ack means the client
                // has applied the snapshot and is back in sync.
                if state.sync_state == ClientSyncState::AwaitingResync {
                    info!("Client {:?} resynced at tick {}", client, tick);
                    state.sync_state = ClientSyncState::Healthy;
                    state.resync_sent_at = None;
                }
            } else {
                warn!(
                    "Client {:?} acked out-of-range tick: current={}, last_acked={}, got={}",
                    client, current, state.acked_tick, tick
                );
            }
        }
    }

    fn handle_assign_client(
        &mut self,
        client: ClientHandle,
        segments: Vec<SegmentId>,
    ) -> Vec<FactoryOutput> {
        let current = self.current_tick();

        info!("Client {:?} assigned {} segments", client, segments.len());

        self.clients.insert(
            client,
            ClientState {
                assigned_segments: segments.clone(),
                // Ready for next tick - they don't need to ack the current tick
                // since they're joining mid-stream
                acked_tick: current,
                sync_state: ClientSyncState::Healthy,
                resync_sent_at: None,
            },
        );

        // Generate world snapshot for initial sync
        let snapshot = self.world.snapshot();

        // Collect pending mutations for the client's segments (HashSet for O(1) lookup)
        let segment_set: std::collections::HashSet<SegmentId> = segments.iter().copied().collect();
        let pending_mutations: Vec<MutationScheduled> = self
            .pending_mutations
            .iter()
            .flat_map(|(_, mutations)| mutations.iter())
            .filter(|m| segment_set.contains(&m.segment_id))
            .map(|m| MutationScheduled {
                request_id: m.request_id,
                segment_id: m.segment_id,
                operations: m.operations.clone(),
                operation_metadata: m.operation_metadata.clone(),
                accepted_at_tick: m.accepted_at_tick,
                apply_at_tick: m.apply_at_tick,
                commit_mode: m.commit_mode,
            })
            .collect();

        vec![
            FactoryOutput::SendWelcome {
                client,
                assigned_segments: segments,
                initial_tick: current,
            },
            FactoryOutput::SendWorldSnapshot {
                client,
                snapshot: Box::new(snapshot),
                pending_mutations,
            },
        ]
    }

    fn handle_client_mutation(
        &mut self,
        client: ClientHandle,
        request: MutationRequest,
    ) -> Vec<FactoryOutput> {
        // Check client exists and is assigned to the segment
        let client_state = match self.clients.get(&client) {
            Some(state) => state,
            None => {
                warn!(
                    "Mutation from unknown client {:?}, request_id={}",
                    client, request.request_id
                );
                return vec![];
            }
        };

        if !client_state.assigned_segments.contains(&request.segment_id) {
            return vec![FactoryOutput::RejectMutation {
                client,
                rejection: MutationRejected {
                    request_id: request.request_id,
                    error: MutationErrorKind::SegmentNotAssigned,
                },
            }];
        }

        // Validate against the projected segment state (current + in-flight mutations).
        // This catches errors at scheduling time so clients never apply mutations
        // that the server would reject.
        if let Err(error) =
            self.validate_against_projected_state(request.segment_id, &request.operations)
        {
            return vec![FactoryOutput::RejectMutation {
                client,
                rejection: MutationRejected {
                    request_id: request.request_id,
                    error,
                },
            }];
        }

        // Schedule the mutation
        let current = self.current_tick();
        let delay = (self.apply_delay_fn)(&request);
        let apply_at_tick = current + delay;

        let scheduled = MutationScheduled {
            request_id: request.request_id,
            segment_id: request.segment_id,
            operations: request.operations.clone(),
            operation_metadata: request.operation_metadata.clone(),
            accepted_at_tick: current,
            apply_at_tick,
            commit_mode: request.commit_mode,
        };

        self.pending_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledMutation {
                request_id: request.request_id,
                segment_id: request.segment_id,
                operations: request.operations,
                operation_metadata: request.operation_metadata,
                accepted_at_tick: current,
                apply_at_tick,
                commit_mode: request.commit_mode,
            });

        debug!(
            "Mutation request_id={} from {:?} scheduled for tick {} (delay={})",
            scheduled.request_id, client, apply_at_tick, delay
        );

        vec![FactoryOutput::BroadcastMutationScheduled(scheduled)]
    }

    fn execute_tick(&mut self) -> Vec<FactoryOutput> {
        // Apply pending mutations before running the simulation
        let applied = self.apply_pending_mutations();

        // Run the simulation
        self.world.run();
        let current = self.current_tick();

        // Build outputs
        let mut outputs = Vec::with_capacity(self.clients.len() + 1);

        // SendTick for each client
        for (&client, state) in &self.clients {
            let incoming_flights = self.collect_incoming_flights(&state.assigned_segments);

            outputs.push(FactoryOutput::SendTick {
                client,
                tick: current,
                incoming_flights,
                mutations_applied: applied.clone(),
                game_state_delta: None,
            });
        }

        // Drift detection — check after building tick outputs
        let drift_outputs = self.check_client_drift(current);
        outputs.extend(drift_outputs);

        // TickCompleted event
        outputs.push(FactoryOutput::TickCompleted { tick: current });

        debug!("Tick {} complete", current);
        outputs
    }

    /// Apply all mutations scheduled for the current tick (before world.run()).
    fn apply_pending_mutations(&mut self) -> Vec<AppliedMutation> {
        // Mutations are keyed by apply_at_tick = accepted_at_tick + delay.
        // current_tick() is the tick *about* to run (world.run() increments it afterward).
        // A mutation with apply_at_tick = N is applied here before world.run() completes
        // tick N-1, taking effect before tick N runs and reported in SendTick { tick: N }.
        let apply_tick = self.world.current_tick() + 1;

        let mutations = match self.pending_mutations.remove(&apply_tick) {
            Some(m) => m,
            None => return vec![],
        };

        let mut applied = Vec::with_capacity(mutations.len());

        for mutation in mutations {
            let result = self.apply_single_mutation(&mutation);

            match result {
                Ok(applied_mutation) => {
                    debug!(
                        "Applied mutation request_id={} on segment {:?} at tick {}",
                        mutation.request_id, mutation.segment_id, apply_tick
                    );
                    applied.push(applied_mutation);
                }
                Err(error_kind) => {
                    // Should not occur after pre-scheduling validation, but handled
                    // defensively for edge cases (e.g. segment removed between schedule
                    // and apply). If hit, server and clients will diverge until resync.
                    warn!(
                        "BUG: Scheduled mutation request_id={} failed at apply time: {:?}",
                        mutation.request_id, error_kind
                    );
                    // Include a failed AppliedMutation with empty mappings so clients
                    // know the mutation didn't go through.
                    applied.push(AppliedMutation {
                        request_id: mutation.request_id,
                        segment_id: mutation.segment_id,
                        operations: vec![],
                        operation_metadata: vec![],
                        id_mappings: IdMappings::default(),
                        item_loss: ItemLossReport::default(),
                        operation_failures: vec![],
                    });
                }
            }
        }

        applied
    }

    fn apply_single_mutation(
        &mut self,
        mutation: &ScheduledMutation,
    ) -> Result<AppliedMutation, MutationErrorKind> {
        match mutation.commit_mode {
            CommitMode::Atomic => self.apply_single_mutation_atomic(mutation),
            CommitMode::BestEffort => self.apply_single_mutation_best_effort(mutation),
        }
    }

    fn apply_single_mutation_atomic(
        &mut self,
        mutation: &ScheduledMutation,
    ) -> Result<AppliedMutation, MutationErrorKind> {
        let result = self.world.mutate_segment(mutation.segment_id, |m| {
            apply_ops_to_mutation(m, &mutation.operations);
        });

        match result {
            Some(Ok(commit_result)) => {
                let id_mappings = build_id_mappings(&commit_result);
                Ok(AppliedMutation {
                    request_id: mutation.request_id,
                    segment_id: mutation.segment_id,
                    operations: mutation.operations.clone(),
                    operation_metadata: mutation.operation_metadata.clone(),
                    id_mappings,
                    item_loss: commit_result.item_loss,
                    operation_failures: vec![],
                })
            }
            Some(Err(err)) => Err(mutation_error_to_kind(err)),
            None => Err(MutationErrorKind::NodeNotFound {
                description: format!("segment {:?} not found at apply time", mutation.segment_id),
            }),
        }
    }

    fn apply_single_mutation_best_effort(
        &mut self,
        mutation: &ScheduledMutation,
    ) -> Result<AppliedMutation, MutationErrorKind> {
        let result = self
            .world
            .mutate_segment_best_effort(mutation.segment_id, |m| {
                apply_ops_to_mutation(m, &mutation.operations);
            });

        match result {
            Some(best_effort) => {
                let id_mappings = build_id_mappings(&best_effort.result);
                let operation_failures = best_effort
                    .failures
                    .iter()
                    .map(|(idx, failure)| {
                        (
                            *idx as u32,
                            OperationFailureInfo {
                                reason: failure.error.to_string(),
                                is_dependency_failure: failure.kind
                                    == factory_core::world::FailureKind::DependencyFailed,
                            },
                        )
                    })
                    .collect();
                Ok(AppliedMutation {
                    request_id: mutation.request_id,
                    segment_id: mutation.segment_id,
                    operations: mutation.operations.clone(),
                    operation_metadata: mutation.operation_metadata.clone(),
                    id_mappings,
                    item_loss: best_effort.result.item_loss,
                    operation_failures,
                })
            }
            None => Err(MutationErrorKind::NodeNotFound {
                description: format!("segment {:?} not found at apply time", mutation.segment_id),
            }),
        }
    }

    fn collect_incoming_flights(&self, _segments: &[SegmentId]) -> Vec<DroneFlightSchedule> {
        // TODO: Collect cross-segment drone flights destined for these segments
        vec![]
    }

    /// Check all clients for drift and emit resync/disconnect outputs as needed.
    fn check_client_drift(&mut self, current: Ticks) -> Vec<FactoryOutput> {
        let mut outputs = Vec::new();

        // Collect client handles to avoid borrow conflict with &mut self
        let client_handles: Vec<ClientHandle> = self.clients.keys().copied().collect();

        for handle in client_handles {
            let state = self.clients.get_mut(&handle).unwrap();
            let drift = current.saturating_sub(state.acked_tick);

            match state.sync_state {
                ClientSyncState::Healthy => {
                    if drift > DRIFT_RESYNC_THRESHOLD {
                        warn!(
                            "Client {:?} drift {} exceeds resync threshold, sending snapshot",
                            handle, drift
                        );
                        state.sync_state = ClientSyncState::NeedsResync;
                    } else if drift > DRIFT_WARNING_THRESHOLD {
                        debug!("Client {:?} drifting: {} ticks behind", handle, drift);
                        state.sync_state = ClientSyncState::Drifting;
                    }
                }
                ClientSyncState::Drifting => {
                    if drift > DRIFT_RESYNC_THRESHOLD {
                        warn!(
                            "Client {:?} drift {} exceeds resync threshold, sending snapshot",
                            handle, drift
                        );
                        state.sync_state = ClientSyncState::NeedsResync;
                    } else if drift <= DRIFT_WARNING_THRESHOLD {
                        state.sync_state = ClientSyncState::Healthy;
                    }
                }
                ClientSyncState::NeedsResync => {
                    // Will send snapshot below after releasing the borrow
                }
                ClientSyncState::AwaitingResync => {
                    if let Some(sent_at) = state.resync_sent_at
                        && current.saturating_sub(sent_at) > RESYNC_TIMEOUT
                    {
                        warn!(
                            "Client {:?} failed to resync within {} ticks, disconnecting",
                            handle, RESYNC_TIMEOUT
                        );
                        outputs.push(FactoryOutput::DisconnectClient {
                            client: handle,
                            reason: format!(
                                "resync timeout: no ack within {} ticks",
                                RESYNC_TIMEOUT
                            ),
                        });
                    }
                }
            }
        }

        // Remove timed-out clients so DisconnectClient is not re-emitted each tick.
        // The transport layer may also send ClientDisconnected (which is idempotent).
        let timed_out: Vec<ClientHandle> = outputs
            .iter()
            .filter_map(|o| {
                if let FactoryOutput::DisconnectClient { client, .. } = o {
                    Some(*client)
                } else {
                    None
                }
            })
            .collect();
        for handle in timed_out {
            self.clients.remove(&handle);
        }

        // Send snapshots for clients that need resync (separate pass to avoid borrow issues).
        let needs_resync: Vec<ClientHandle> = self
            .clients
            .iter()
            .filter(|(_, s)| s.sync_state == ClientSyncState::NeedsResync)
            .map(|(&h, _)| h)
            .collect();

        // Snapshot once — all resyncing clients share the same world state.
        let shared_snapshot = if !needs_resync.is_empty() {
            Some(self.world.snapshot())
        } else {
            None
        };

        for handle in needs_resync {
            let state = self.clients.get(&handle).unwrap();
            let segment_set: std::collections::HashSet<SegmentId> =
                state.assigned_segments.iter().copied().collect();

            let pending_mutations: Vec<MutationScheduled> = self
                .pending_mutations
                .iter()
                .flat_map(|(_, mutations)| mutations.iter())
                .filter(|m| segment_set.contains(&m.segment_id))
                .map(|m| MutationScheduled {
                    request_id: m.request_id,
                    segment_id: m.segment_id,
                    operations: m.operations.clone(),
                    operation_metadata: m.operation_metadata.clone(),
                    accepted_at_tick: m.accepted_at_tick,
                    apply_at_tick: m.apply_at_tick,
                    commit_mode: m.commit_mode,
                })
                .collect();

            outputs.push(FactoryOutput::SendWorldSnapshot {
                client: handle,
                snapshot: Box::new(shared_snapshot.clone().unwrap()),
                pending_mutations,
            });

            let state = self.clients.get_mut(&handle).unwrap();
            state.sync_state = ClientSyncState::AwaitingResync;
            state.resync_sent_at = Some(current);
        }

        outputs
    }

    /// Validate `new_ops` against the projected segment state after all currently-pending
    /// mutations for the same segment have been applied (in tick order).
    ///
    /// Returns `Ok(())` if the mutation would succeed, `Err(kind)` if it would fail.
    /// This is called at scheduling time so that clients never apply mutations the server
    /// would reject at apply time.
    fn validate_against_projected_state(
        &self,
        segment_id: SegmentId,
        new_ops: &[MutationOp],
    ) -> Result<(), MutationErrorKind> {
        // Clone the current segment — Segment derives Clone, so this is safe and correct.
        let segment_arc = match self.world.segment(segment_id) {
            Some(arc) => arc,
            None => {
                return Err(MutationErrorKind::NodeNotFound {
                    description: format!("segment {:?} not found", segment_id),
                });
            }
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned").clone();
        let registry = self.world.slot_limit_registry();

        // Apply all pending mutations for this segment in tick order to build the
        // projected state that will exist when the new mutation is applied.
        // If a pending mutation itself fails on the clone (segment unchanged), we continue
        // — this matches what happens at apply time (atomic, all-or-nothing commit).
        for pending in self
            .pending_mutations
            .values()
            .flat_map(|v| v.iter())
            .filter(|m| m.segment_id == segment_id)
        {
            let mut m = segment.begin_mutation();
            apply_ops_to_mutation(&mut m, &pending.operations);
            let _ = m.commit(registry);
        }

        // Validate the new ops against the projected state.
        let mut m = segment.begin_mutation();
        apply_ops_to_mutation(&mut m, new_ops);
        m.commit(registry)
            .map(|_| ())
            .map_err(mutation_error_to_kind)
    }
}

/// Apply a list of `MutationOp`s to a `SegmentMutation`.
fn apply_ops_to_mutation(m: &mut factory_core::world::SegmentMutation<'_>, ops: &[MutationOp]) {
    for op in ops {
        match op {
            MutationOp::AddFactory { spec } => {
                m.add_factory(spec.clone());
            }
            MutationOp::AddStorage { spec } => {
                m.add_storage(spec.clone());
            }
            MutationOp::AddRouter { spec } => {
                m.add_router(spec.clone());
            }
            MutationOp::AddEdge { spec } => {
                m.add_edge(spec.clone());
            }
            MutationOp::AddStation { spec } => {
                m.add_station(spec.clone());
            }
            MutationOp::RemoveFactory { id, cascade } => {
                if *cascade {
                    m.remove_factory(*id);
                } else {
                    m.remove_factory_only(*id);
                }
            }
            MutationOp::RemoveStorage { id, cascade } => {
                if *cascade {
                    m.remove_storage(*id);
                } else {
                    m.remove_storage_only(*id);
                }
            }
            MutationOp::RemoveRouter { id, cascade } => {
                if *cascade {
                    m.remove_router(*id);
                } else {
                    m.remove_router_only(*id);
                }
            }
            MutationOp::RemoveBelt { id } => {
                m.remove_belt(*id);
            }
            MutationOp::SetFactoryRecipe {
                factory_id,
                recipe,
                ticks_per_cycle,
            } => {
                m.set_factory_recipe(*factory_id, recipe.clone(), *ticks_per_cycle);
            }
            MutationOp::ClearFactoryRecipe { factory_id } => {
                m.clear_factory_recipe(*factory_id);
            }
            MutationOp::ResizeFactoryBuffers {
                factory_id,
                target_inputs,
                target_outputs,
            } => {
                m.resize_factory_buffers(*factory_id, *target_inputs, *target_outputs);
            }
            MutationOp::SetFactoryRecipeWithBuffers {
                factory_id,
                recipe,
                ticks_per_cycle,
            } => {
                // Use default fluid capacities (0) — game layer should set fluid
                // buffers separately via fluid network APIs if needed.
                m.set_factory_recipe_with_buffers(
                    *factory_id,
                    recipe.clone(),
                    *ticks_per_cycle,
                    0,
                    0,
                );
            }
            MutationOp::ConnectBeltToRouter {
                belt_id,
                belt_end,
                router_id,
                port_slot,
            } => {
                m.connect_belt_to_router(*belt_id, *belt_end, *router_id, *port_slot);
            }
            MutationOp::DisconnectBeltEnd { belt_id, belt_end } => {
                m.disconnect_belt_end(*belt_id, *belt_end);
            }
        }
    }
}

/// Build `IdMappings` from a `CommitResult`.
fn build_id_mappings(result: &CommitResult) -> IdMappings {
    IdMappings {
        factories: result
            .factory_id_map
            .iter()
            .map(|(pending, actual)| (pending.0 as u32, *actual))
            .collect(),
        storages: result
            .storage_id_map
            .iter()
            .map(|(pending, actual)| (pending.0 as u32, *actual))
            .collect(),
        routers: result
            .router_id_map
            .iter()
            .map(|(pending, actual)| (pending.0 as u32, *actual))
            .collect(),
        belts: result
            .belt_id_map
            .iter()
            .map(|(pending, actual)| (pending.0 as u32, *actual))
            .collect(),
    }
}

/// Convert a `MutationError` from factory-core into a protocol `MutationErrorKind`.
fn mutation_error_to_kind(err: MutationError) -> MutationErrorKind {
    MutationErrorKind::MutationFailed {
        reason: err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::SlotLimitConfig;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::StorageSpec;
    use factory_types::SlotLimitConfigId;

    fn setup_with_segment() -> (FactorySubsystem, SegmentId, SlotLimitConfigId) {
        let mut world = World::new();
        let power_node = world.add_power_node();
        let _network = world.network_for_node(power_node).unwrap();
        let pg = world.add_passive_generator(10000);
        world.attach_passive_generator(pg, power_node).unwrap();
        let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = SegmentBuilder::new()
            .storage(100, cfg)
            .build_with_world(&world);
        let segment_id = world.add_segment(segment).unwrap();

        let mut subsystem = FactorySubsystem::new(world);

        // Assign client 1 to this segment
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![segment_id],
        });

        (subsystem, segment_id, cfg)
    }

    // =========================================================================
    // Existing Tests (updated for new SendTick fields)
    // =========================================================================

    #[test]
    fn new_subsystem_starts_at_tick_zero() {
        let subsystem = FactorySubsystem::empty();
        assert_eq!(subsystem.current_tick(), 0);
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn all_clients_ready_with_no_clients() {
        let subsystem = FactorySubsystem::empty();
        assert!(subsystem.all_clients_ready());
    }

    #[test]
    fn assign_client_produces_welcome_and_snapshot() {
        let mut subsystem = FactorySubsystem::empty();
        let outputs = subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![SegmentId::new(0, 0)],
        });

        assert_eq!(outputs.len(), 2);
        match &outputs[0] {
            FactoryOutput::SendWelcome {
                client,
                assigned_segments,
                initial_tick,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(assigned_segments.len(), 1);
                assert_eq!(*initial_tick, 0);
            }
            _ => panic!("Expected SendWelcome"),
        }
        match &outputs[1] {
            FactoryOutput::SendWorldSnapshot {
                client,
                snapshot,
                pending_mutations,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(snapshot.current_tick, 0);
                assert!(pending_mutations.is_empty());
            }
            _ => panic!("Expected SendWorldSnapshot"),
        }
    }

    #[test]
    fn try_tick_waits_for_ack() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });

        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());

        let outputs = subsystem.try_tick();
        assert!(outputs.is_empty());

        subsystem.process(FactoryInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });
        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn force_tick_ignores_acks() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });

        subsystem.force_tick();

        let outputs = subsystem.force_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn client_disconnect_removes_state() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        assert_eq!(subsystem.client_count(), 1);

        subsystem.process(FactoryInput::ClientDisconnected {
            client: ClientHandle(1),
        });
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn tick_produces_outputs_for_each_client() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(2),
            segments: vec![],
        });

        let outputs = subsystem.try_tick();

        assert_eq!(outputs.len(), 3);
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, FactoryOutput::TickCompleted { .. }))
        );
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, FactoryOutput::SendTick { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn client_segments_returns_assigned() {
        let mut subsystem = FactorySubsystem::empty();

        let segments = vec![SegmentId::new(0, 0), SegmentId::new(1, 0)];
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: segments.clone(),
        });

        assert_eq!(
            subsystem.client_segments(ClientHandle(1)),
            Some(segments.as_slice())
        );
        assert_eq!(subsystem.client_segments(ClientHandle(99)), None);
    }

    #[test]
    fn clients_iterator() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(2),
            segments: vec![],
        });

        let clients: Vec<_> = subsystem.clients().collect();
        assert_eq!(clients.len(), 2);
        assert!(clients.contains(&ClientHandle(1)));
        assert!(clients.contains(&ClientHandle(2)));
    }

    // =========================================================================
    // Mutation Scheduling Tests
    // =========================================================================

    #[test]
    fn mutation_from_unknown_client_ignored() {
        let mut subsystem = FactorySubsystem::empty();
        let outputs = subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(99),
            request: MutationRequest {
                request_id: 1,
                segment_id: SegmentId::new(0, 0),
                operations: vec![],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });
        assert!(outputs.is_empty());
    }

    #[test]
    fn mutation_on_unassigned_segment_rejected() {
        let mut subsystem = FactorySubsystem::empty();
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![SegmentId::new(0, 0)],
        });

        let outputs = subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id: SegmentId::new(99, 0), // Not assigned
                operations: vec![],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            FactoryOutput::RejectMutation { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 1);
                assert!(matches!(
                    rejection.error,
                    MutationErrorKind::SegmentNotAssigned
                ));
            }
            _ => panic!("Expected RejectMutation"),
        }
    }

    #[test]
    fn mutation_on_nonexistent_segment_rejected() {
        let mut subsystem = FactorySubsystem::empty();
        // Assign a segment that doesn't exist in the world
        let seg = SegmentId::new(42, 0);
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![seg],
        });

        let outputs = subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id: seg,
                operations: vec![],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });

        assert_eq!(outputs.len(), 1);
        assert!(matches!(
            &outputs[0],
            FactoryOutput::RejectMutation { rejection, .. }
            if matches!(rejection.error, MutationErrorKind::NodeNotFound { .. })
        ));
    }

    #[test]
    fn valid_mutation_produces_broadcast() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        let outputs = subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 42,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            FactoryOutput::BroadcastMutationScheduled(scheduled) => {
                assert_eq!(scheduled.request_id, 42);
                assert_eq!(scheduled.segment_id, segment_id);
                assert_eq!(scheduled.operations.len(), 1);
                assert_eq!(scheduled.accepted_at_tick, subsystem.current_tick());
                assert_eq!(
                    scheduled.apply_at_tick,
                    subsystem.current_tick() + DEFAULT_APPLY_DELAY
                );
            }
            _ => panic!("Expected BroadcastMutationScheduled"),
        }

        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    // =========================================================================
    // Mutation Application Tests
    // =========================================================================

    #[test]
    fn mutation_applied_at_scheduled_tick() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Submit mutation (will be scheduled for tick 1)
        subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
            },
        });

        // Before tick: 1 storage exists
        assert_eq!(
            subsystem
                .world()
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .storage_count(),
            1
        );

        // Force tick — mutation should be applied
        let outputs = subsystem.force_tick();

        // After tick: 2 storages exist
        assert_eq!(
            subsystem
                .world()
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .storage_count(),
            2
        );

        // SendTick should contain the applied mutation
        let send_tick = outputs
            .iter()
            .find(|o| matches!(o, FactoryOutput::SendTick { .. }))
            .unwrap();
        match send_tick {
            FactoryOutput::SendTick {
                mutations_applied, ..
            } => {
                assert_eq!(mutations_applied.len(), 1);
                assert_eq!(mutations_applied[0].request_id, 1);
                assert_eq!(mutations_applied[0].id_mappings.storages.len(), 1);
            }
            _ => unreachable!(),
        }

        // Pending queue should be empty
        assert_eq!(subsystem.pending_mutation_count(), 0);
    }

    #[test]
    fn no_mutations_applied_when_none_scheduled() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.force_tick();
        let send_tick = outputs
            .iter()
            .find(|o| matches!(o, FactoryOutput::SendTick { .. }))
            .unwrap();
        match send_tick {
            FactoryOutput::SendTick {
                mutations_applied, ..
            } => {
                assert!(mutations_applied.is_empty());
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn custom_apply_delay() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Set a 3-tick delay
        subsystem.set_apply_delay(|_| 3);

        subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
            },
        });

        // Tick 1: no mutation applied yet
        let outputs = subsystem.force_tick();
        assert!(get_applied_mutations(&outputs).is_empty());

        // Tick 2: still not applied
        let outputs = subsystem.force_tick();
        assert!(get_applied_mutations(&outputs).is_empty());

        // Tick 3: mutation applied
        let outputs = subsystem.force_tick();
        assert_eq!(get_applied_mutations(&outputs).len(), 1);
    }

    #[test]
    fn multiple_mutations_same_tick() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Submit two mutations at the same tick
        subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(100, cfg),
                }],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });
        subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(200, cfg),
                }],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });

        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied.len(), 2);

        // Both storages should have been added (started with 1)
        assert_eq!(
            subsystem
                .world()
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .storage_count(),
            3
        );
    }

    #[test]
    fn id_mappings_populated_for_add_ops() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        subsystem.process(FactoryInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![
                    MutationOp::AddStorage {
                        spec: StorageSpec::new(100, cfg),
                    },
                    MutationOp::AddRouter {
                        spec: factory_core::world::RouterSpec {
                            priority_input_count: 1,
                            rr_input_count: 0,
                            priority_output_count: 0,
                            rr_output_count: 1,
                        },
                    },
                ],
                operation_metadata: vec![],
                commit_mode: CommitMode::Atomic,
            },
        });

        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied.len(), 1);

        let mappings = &applied[0].id_mappings;
        assert_eq!(mappings.storages.len(), 1);
        assert_eq!(mappings.routers.len(), 1);
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    fn get_applied_mutations(outputs: &[FactoryOutput]) -> &[AppliedMutation] {
        for output in outputs {
            if let FactoryOutput::SendTick {
                mutations_applied, ..
            } = output
            {
                return mutations_applied;
            }
        }
        &[]
    }
}
