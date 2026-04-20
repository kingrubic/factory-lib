//! Synchronous state machine for factory simulation.
//!
//! This crate provides `DedicatedServer`, a pure synchronous API for running
//! factory simulation ticks. It is transport-agnostic - networking is handled
//! by the embedding application.
//!
//! `DedicatedServer { host: SimHost, server: ServerSubsystem }` is the top-level
//! container and the sole owner of `Universe` on the server side. The non-owning
//! `ServerSubsystem` sidecar holds client registry, pending mutations, and the
//! apply-delay function. Methods that need to mutate both `Universe` and sidecar
//! fields live on the transient `ServerView<'a>` wrapper, constructed via
//! `DedicatedServer::view_mut`.
//!
//! `ServerView::try_tick` / `force_tick` take a `cache_sink` callback parameter
//! that fires for every successful per-segment commit. `DedicatedServer`'s
//! forwarders supply a no-op closure internally so their public signatures are
//! unchanged. `ListenHost` (in a future crate) supplies a real sink that routes
//! commits into client-side cache sync.
//!
//! # Usage
//!
//! ```ignore
//! let mut server = DedicatedServer::new(universe);
//!
//! // Client connects (your networking layer handles this)
//! let outputs = server.process(ServerInput::AssignClient {
//!     client: ClientHandle(1),
//!     worlds: vec![factory_types::WorldId(0)],
//! });
//!
//! // Client sends mutation
//! let outputs = server.process(ServerInput::ClientMutation {
//!     client: ClientHandle(1),
//!     request: MutationRequest { .. },
//! });
//!
//! // Game loop
//! let outputs = server.try_tick(); // or force_tick()
//! for output in outputs {
//!     match output {
//!         ServerOutput::SendTick { client, .. } => { /* send via your network */ }
//!         ServerOutput::TickCompleted { tick } => { /* tick completed */ }
//!         _ => {}
//!     }
//! }
//! ```

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use factory_core::world::{
    CommitResult, MutationError, Universe, UniverseSnapshot, apply_power_topology_ops,
};
use factory_protocol::DroneFlightSchedule;
use factory_protocol::mutation::{
    AppliedMutation, CommitMode, IdMappings, MutationErrorKind, MutationOp, MutationRejected,
    MutationRequest, MutationScheduled, OperationFailureInfo, WireStaleRefDetail,
    WireValidationError, apply_ops_to_mutation, collect_wire_validation_failures,
    validate_wire_ops,
};
use factory_protocol::power_topology::{
    AppliedPowerTopology, PowerTopologyErrorKind, PowerTopologyOp, PowerTopologyRejected,
    PowerTopologyRequest, PowerTopologyScheduled,
};
use factory_types::{FactoryRef, SegmentId, Ticks, WorldId};
use tracing::{debug, info, warn};

/// Unique identifier for a connected client.
///
/// Game assigns these - factory subsystem doesn't care how clients are identified
/// by the transport layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientHandle(pub u64);

/// Input events processed by the factory subsystem.
#[derive(Debug, Clone)]
pub enum ServerInput {
    /// Client acknowledged a tick.
    ClientTickAck { client: ClientHandle, tick: Ticks },
    /// Client disconnected.
    ClientDisconnected { client: ClientHandle },
    /// Assign worlds to a client.
    AssignClient {
        client: ClientHandle,
        worlds: Vec<WorldId>,
    },
    /// Client requests a mutation on a segment.
    ClientMutation {
        client: ClientHandle,
        request: MutationRequest,
    },
    /// Client requests a world-scoped power-topology mutation.
    ClientPowerTopology {
        client: ClientHandle,
        request: PowerTopologyRequest,
    },
    /// Client requests a resync because its locally-computed state hash
    /// diverged from a server-broadcast [`Universe::state_hash`] checksum (or
    /// for any other reason the client considers its local universe
    /// untrustworthy). The server responds with a [`ServerOutput::SendUniverseSnapshot`]
    /// and marks the client [`ClientSyncState::AwaitingResync`] until the
    /// next ack arrives or [`RESYNC_TIMEOUT`] elapses.
    ///
    /// `at_tick` is the client's local tick at the time it noticed the
    /// mismatch; `local_checksum` is the client's hash at that tick.
    /// Both are passed through for logging / future delta-resync optimisations
    /// and are not load-bearing for the snapshot response itself.
    ///
    /// [`Universe::state_hash`]: factory_core::world::Universe::state_hash
    ClientRequestResync {
        client: ClientHandle,
        world: WorldId,
        at_tick: Ticks,
        local_checksum: u64,
    },
}

/// Output events produced by the factory subsystem.
#[derive(Debug, Clone)]
pub enum ServerOutput {
    /// Send tick data to a client.
    SendTick {
        client: ClientHandle,
        tick: Ticks,
        incoming_flights: Vec<DroneFlightSchedule>,
        mutations_applied: Vec<AppliedMutation>,
        /// Power-topology requests applied this tick. Parallel to
        /// [`Self::SendTick::mutations_applied`] for the power-topology wire family.
        power_topology_applied: Vec<AppliedPowerTopology>,
        /// Authoritative `Universe::state_hash` entries at the end of this
        /// tick. Non-empty on every `CHECKSUM_INTERVAL_TICKS`-th tick, empty
        /// otherwise.
        ///
        /// Shared across all clients for the same tick (the server computes
        /// it once): `Arc<[...]>` so the same allocation fans out to every
        /// connected client. Clients compare against their local hash and
        /// issue a [`ServerInput::ClientRequestResync`] on mismatch.
        world_checksums: Arc<[(WorldId, u64)]>,
    },
    /// Send welcome message to a newly assigned client.
    SendWelcome {
        client: ClientHandle,
        assigned_segments: Vec<SegmentId>,
        initial_tick: Ticks,
    },
    /// Broadcast a scheduled mutation to all clients.
    BroadcastMutationScheduled(MutationScheduled),
    /// Broadcast a scheduled power-topology request to all clients.
    BroadcastPowerTopologyScheduled(PowerTopologyScheduled),
    /// Send a full universe snapshot to a client (initial sync or resync).
    SendUniverseSnapshot {
        client: ClientHandle,
        snapshot: Box<UniverseSnapshot>,
        /// Mutations scheduled but not yet applied. Client queues these
        /// for future application at their `apply_at_tick`.
        pending_mutations: Vec<MutationScheduled>,
        /// Power-topology requests scheduled but not yet applied,
        /// filtered to worlds the target client is assigned to. Sibling
        /// of `pending_mutations` for the power-topology wire family.
        pending_power_topology: Vec<PowerTopologyScheduled>,
    },
    /// Reject a mutation request (sent only to originating client).
    RejectMutation {
        client: ClientHandle,
        rejection: MutationRejected,
    },
    /// Reject a power-topology request (sent only to originating client).
    RejectPowerTopology {
        client: ClientHandle,
        rejection: PowerTopologyRejected,
    },
    /// Disconnect a client (drift timeout exceeded).
    DisconnectClient {
        client: ClientHandle,
        reason: String,
    },
    /// A tick has completed.
    TickCompleted { tick: Ticks },
}

/// Observable sync state for a connected client.
///
/// Two orthogonal concerns share this enum for API shape, but internally
/// they are separate: `last_ack_tick` (liveness, monotonic) and
/// `awaiting_resync` (transient recovery flag) live as independent fields
/// on `ClientState`. `Healthy` is "no resync in flight"; `AwaitingResync`
/// is "we've shipped a snapshot in response to a `ClientRequestResync`
/// and are waiting for the next ack to confirm recovery."
///
/// Drift-based intermediate states (`Drifting` / `NeedsResync`) from the
/// pre-Refactor-A server-initiated resync machine are gone. Resync is
/// now client-initiated via [`ServerInput::ClientRequestResync`], so the
/// server no longer speculates about when a client should resync — it
/// only responds when asked. Liveness enforcement is a single hard
/// timeout ([`LIVENESS_TIMEOUT_TICKS`]) on the last observed ack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientSyncState {
    /// Client is in normal operation. No resync in flight.
    Healthy,
    /// Client requested a resync and the server has shipped a snapshot.
    /// Stays in this state until the client acks any tick post-snapshot
    /// or hits [`RESYNC_TIMEOUT`] and is disconnected.
    AwaitingResync,
}

/// Internal state for a connected client.
struct ClientState {
    /// Worlds this client is subscribed to.
    #[allow(dead_code)] // Read when multi-World support is added
    assigned_worlds: Vec<WorldId>,
    /// Segments derived from assigned worlds (cached for mutation validation).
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
    /// Originating client. Carried through scheduling so that apply-time
    /// stale-ref failures can be routed back to the submitter as a
    /// `MutationRejected`, mirroring schedule-time rejection.
    originator: ClientHandle,
}

/// A power-topology request that has been accepted and is waiting to be applied.
///
/// Phase 7 currently drops apply-time failures into the broadcast
/// [`AppliedPowerTopology::op_failures`] rather than routing them as a
/// targeted `RejectPowerTopology` back to `originator` the way segment
/// mutations do. `accepted_at_tick` / `apply_at_tick` / `commit_mode`
/// are reshipped in `SendUniverseSnapshot.pending_power_topology` so a
/// late-joining or resyncing client can rehydrate their scheduled queue
/// at the same apply tick as the server.
struct ScheduledPowerTopology {
    request_id: u64,
    world_id: WorldId,
    ops: Vec<PowerTopologyOp>,
    op_metadata: Vec<Option<Vec<u8>>>,
    accepted_at_tick: Ticks,
    apply_at_tick: Ticks,
    commit_mode: CommitMode,
    originator: ClientHandle,
}

/// Default apply delay: apply on the very next tick.
const DEFAULT_APPLY_DELAY: Ticks = 1;

/// Reserved [`ClientHandle`] for `factory_host::ListenHost`'s in-process
/// local client. Listen-host registers exactly one client via this handle
/// on construction; Phase 5 of Refactor A routes every
/// `LocalClientRequest` through `ServerView::process` under this identity
/// so the loopback exercises the same pipeline as a networked client.
///
/// Picked at the far end of the `u64` range so sequential test handles
/// (`ClientHandle(1)`, `ClientHandle(2)`, …) never collide with it by
/// accident.
pub const LISTEN_HOST_LOCAL_CLIENT: ClientHandle = ClientHandle(u64::MAX);

/// Ticks of silence (no `ClientTickAck`) after which the server
/// unilaterally disconnects a client.
///
/// This is a pure liveness timeout: it is independent of drift-based
/// resync (which is now client-initiated via
/// [`ServerInput::ClientRequestResync`]). A client that is falling
/// behind but still acking ticks will never hit this; a client that has
/// gone silent for any reason (crash, network partition, buggy
/// implementation) will.
///
/// # u16 generation sidecar precondition (#76)
///
/// The per-entity generation sidecars used for wire-ABA validation are
/// `u16`. ABA correctness requires that no client's view can be stale
/// enough for the generation field to wrap past the server's current
/// value. Concretely:
///
/// ```text
/// LIVENESS_TIMEOUT_TICKS × max_per_slot_reuse_per_tick < u16::MAX / 2 (= 32767)
/// ```
///
/// At the current value `600`, this allows up to ~54 reuses of the
/// same slot per tick before the precondition breaks — wildly above any
/// realistic factory-sim workload.
///
/// **If you raise `LIVENESS_TIMEOUT_TICKS`, re-check this math.** If
/// the product ever approaches `u16::MAX / 2`, widen the sidecar fields
/// (currently `Segment::fluid_network_generations: Vec<u16>`) to
/// `u32` — and the matching wire types
/// (`factory_protocol::WireFluidNetworkRef::generation`) with them —
/// *before* bumping the threshold.
const LIVENESS_TIMEOUT_TICKS: Ticks = 600;

/// Ticks to wait for resync ack before disconnecting a client that is
/// in [`ClientSyncState::AwaitingResync`].
///
/// Distinct from [`LIVENESS_TIMEOUT_TICKS`]: a healthy-but-silent
/// client hits the liveness timeout; a client that asked for resync but
/// never acked the snapshot hits this one.
const RESYNC_TIMEOUT: Ticks = 600;

/// Synchronous factory simulation state machine.
///
/// This is the authoritative simulation subsystem. It manages the `Universe` and
/// coordinates tick advancement with connected clients via lockstep synchronization.
///
/// Mutations flow: client request → validate → schedule → broadcast scheduled →
/// apply at `apply_at_tick` → include `AppliedMutation` in `SendTick`.
pub struct ServerSubsystem {
    /// Connected clients and their state.
    clients: HashMap<ClientHandle, ClientState>,
    /// Mutations queued for future application, keyed by apply tick.
    pending_mutations: BTreeMap<Ticks, Vec<ScheduledMutation>>,
    /// Power-topology requests queued for future application, keyed by
    /// apply tick. Drained in the same pre-tick slot as
    /// [`Self::pending_mutations`] so both families apply deterministically
    /// at `apply_at_tick` before `universe.run()`.
    pending_power_topology: BTreeMap<Ticks, Vec<ScheduledPowerTopology>>,
    /// Game-configurable delay function. Returns the number of ticks to delay
    /// before applying a mutation. Default: 1 (apply next tick).
    apply_delay_fn: Box<dyn Fn(&MutationRequest) -> Ticks>,
}

/// Transient bundle of disjoint `&mut` borrows into a `ServerSubsystem` plus a
/// `Universe` borrowed from an external `SimHost`. Methods that need to mutate
/// `Universe` and `ServerSubsystem` fields (client registry, pending mutations,
/// etc.) at the same time live here instead of on `ServerSubsystem`, so the
/// borrow checker can see the two borrows as disjoint fields of the view.
///
/// Constructed by `DedicatedServer::view_mut` (and in the future by
/// `ListenHost`), which owns the `SimHost` and hands out the `&mut Universe`.
/// Internal helpers called from multiple `ServerView` methods take disjoint
/// field parameters directly (`&mut Universe`, `&mut HashMap<_, _>`, ...) as free
/// functions to avoid coarse `&mut self` reborrows.
///
/// `try_tick` / `force_tick` take a `cache_sink: &mut dyn FnMut(SegmentId,
/// &CommitResult)` parameter — callers cannot drive the server without
/// supplying one. The sink fires for every successful per-segment commit
/// inside `apply_single_mutation_atomic` / `_best_effort`, which is exactly
/// the point `ListenHost` routes commits into client-side cache sync.
pub struct ServerView<'a> {
    universe: &'a mut Universe,
    server: &'a mut ServerSubsystem,
}

/// Owns a `SimHost` plus a `ServerSubsystem` sidecar. Top-level container for
/// the authoritative dedicated-server deployment; sole owner of `Universe` on the
/// server side.
pub struct DedicatedServer {
    host: factory_core::SimHost,
    server: ServerSubsystem,
}

impl DedicatedServer {
    /// Creates a new dedicated server with the given universe.
    pub fn new(universe: Universe) -> Self {
        Self {
            host: factory_core::SimHost::new(universe),
            server: ServerSubsystem {
                clients: HashMap::new(),
                pending_mutations: BTreeMap::new(),
                pending_power_topology: BTreeMap::new(),
                apply_delay_fn: Box::new(|_| DEFAULT_APPLY_DELAY),
            },
        }
    }

    /// Creates an empty dedicated server with a new universe.
    pub fn empty() -> Self {
        Self::new(Universe::new())
    }

    /// Returns a transient `ServerView` bundling `&mut Universe` with the sidecar.
    pub fn view_mut(&mut self) -> ServerView<'_> {
        ServerView {
            universe: self.host.universe_mut(),
            server: &mut self.server,
        }
    }

    /// Returns a reference to the underlying `ServerSubsystem` sidecar.
    pub fn sidecar(&self) -> &ServerSubsystem {
        &self.server
    }

    /// Returns a mutable reference to the underlying `ServerSubsystem` sidecar.
    pub fn sidecar_mut(&mut self) -> &mut ServerSubsystem {
        &mut self.server
    }

    /// Returns a reference to the universe.
    pub fn universe(&self) -> &Universe {
        self.host.universe()
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.host.universe().current_tick()
    }

    /// Sets the apply delay function for mutations.
    ///
    /// The function receives the mutation request and returns the number of ticks
    /// to delay before applying. Default is 1 (apply on the next tick).
    /// Use this to implement construction delays based on building type, size, etc.
    pub fn set_apply_delay(&mut self, f: impl Fn(&MutationRequest) -> Ticks + 'static) {
        self.server.apply_delay_fn = Box::new(f);
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ServerInput) -> Vec<ServerOutput> {
        self.view_mut().process(input)
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    pub fn try_tick(&mut self) -> Vec<ServerOutput> {
        self.view_mut().try_tick(&mut |_, _| {}, &mut |_, _| {})
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    ///
    /// Use this for single-player mode or when clients are considered optional.
    pub fn force_tick(&mut self) -> Vec<ServerOutput> {
        self.view_mut().force_tick(&mut |_, _| {}, &mut |_, _| {})
    }

    /// Returns whether all clients have acknowledged the current tick.
    pub fn all_clients_ready(&self) -> bool {
        self.server.all_clients_ready(self.host.universe())
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.server.client_count()
    }

    /// Returns the segments assigned to a client.
    pub fn client_segments(&self, client: ClientHandle) -> Option<&[SegmentId]> {
        self.server.client_segments(client)
    }

    /// Returns an iterator over all client handles.
    pub fn clients(&self) -> impl Iterator<Item = ClientHandle> + '_ {
        self.server.clients()
    }

    /// Returns the number of mutations pending application.
    pub fn pending_mutation_count(&self) -> usize {
        self.server.pending_mutation_count()
    }

    /// Returns the sync state of a client.
    pub fn client_sync_state(&self, client: ClientHandle) -> Option<ClientSyncState> {
        self.server.client_sync_state(client)
    }

    /// Returns the last acked tick for a client.
    pub fn client_acked_tick(&self, client: ClientHandle) -> Option<Ticks> {
        self.server.client_acked_tick(client)
    }
}

impl ServerSubsystem {
    /// Constructs a bare `ServerSubsystem` sidecar (no `Universe` ownership)
    /// with a caller-supplied apply-delay function. Used by
    /// `factory-host::ListenHost` which owns the shared `SimHost` externally.
    ///
    /// `apply_delay_fn` returns the number of ticks to delay before applying
    /// a scheduled mutation. `ListenHost::new` passes a minimum-delay
    /// closure (`|_| 1`): `execute_tick_impl` drains the pending-mutations
    /// queue at `current_tick + 1`, so a delay of 1 is the smallest value
    /// that causes the mutation to apply during the very next `tick()`
    /// call (delay 0 would land at `current_tick` which the drain never
    /// revisits, stranding the mutation forever). This preserves the
    /// synchronous-mutation feel of the old `ClientSubsystem::new_offline`
    /// path.
    pub fn new_bare(apply_delay_fn: Box<dyn Fn(&MutationRequest) -> Ticks>) -> Self {
        Self {
            clients: HashMap::new(),
            pending_mutations: BTreeMap::new(),
            pending_power_topology: BTreeMap::new(),
            apply_delay_fn,
        }
    }

    /// Replaces the apply-delay function.
    pub fn set_apply_delay_fn(&mut self, f: Box<dyn Fn(&MutationRequest) -> Ticks>) {
        self.apply_delay_fn = f;
    }

    /// Returns whether all clients have acknowledged the current tick.
    ///
    /// Returns `true` if there are no clients (allows single-player mode).
    ///
    /// Clients in `AwaitingResync` state are excluded from the check: a resync snapshot
    /// has already been sent, so the server should not stall waiting for their acks.
    pub fn all_clients_ready(&self, universe: &Universe) -> bool {
        let current = universe.current_tick();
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

    /// Registers the in-process local client for `factory_host::ListenHost`.
    /// Must be called exactly once, typically during `ListenHost::new()`.
    /// Subsequent segment additions must be mirrored via
    /// [`append_client_segment`](Self::append_client_segment) so the
    /// local client's ownership set matches the shared universe.
    ///
    /// Does NOT emit welcome / snapshot outputs (those are pointless for
    /// loopback; the client already shares memory with the server).
    pub fn register_listen_host_local_client(&mut self, current_tick: Ticks) {
        debug_assert!(
            !self.clients.contains_key(&LISTEN_HOST_LOCAL_CLIENT),
            "listen-host local client already registered"
        );
        self.clients.insert(
            LISTEN_HOST_LOCAL_CLIENT,
            ClientState {
                assigned_worlds: Vec::new(),
                assigned_segments: Vec::new(),
                acked_tick: current_tick,
                sync_state: ClientSyncState::Healthy,
                resync_sent_at: None,
            },
        );
    }

    /// Appends `segment` to a client's assigned-segment list if not
    /// already present. Used by `factory_host::ListenHost::add_segment`
    /// to keep the local client's ownership in sync with the shared
    /// universe. No-op for unknown clients.
    pub fn append_client_segment(&mut self, client: ClientHandle, segment: SegmentId) {
        if let Some(state) = self.clients.get_mut(&client)
            && !state.assigned_segments.contains(&segment)
        {
            state.assigned_segments.push(segment);
        }
    }

    /// Removes `segment` from a client's assigned-segment list.
    /// Symmetric counterpart to [`append_client_segment`](Self::append_client_segment).
    /// No-op if the client is unknown or does not own the segment.
    pub fn remove_client_segment(&mut self, client: ClientHandle, segment: SegmentId) {
        if let Some(state) = self.clients.get_mut(&client) {
            state.assigned_segments.retain(|&s| s != segment);
        }
    }

    /// Stamp `tick` as the last-ack timestamp for a registered client
    /// without going through the full `ClientTickAck` input path.
    /// Intended for `factory_host::ListenHost::tick`, which has no real
    /// network peers and needs its in-process local client to count as
    /// "live" for the liveness timeout ([`LIVENESS_TIMEOUT_TICKS`]).
    ///
    /// Unlike [`handle_tick_ack`], this is a silent monotonic write:
    /// ticks older than the current stamp are absorbed without warning,
    /// and future ticks are capped by the caller. No state transition
    /// side effects.
    ///
    /// Must only be called on clients synthesized in a single-process
    /// listen-host: faking acks for a real remote client would silence
    /// its real liveness signal.
    ///
    /// [`handle_tick_ack`]: Self::handle_tick_ack
    pub fn ack_client_for_listen_host(&mut self, client: ClientHandle, tick: Ticks) {
        if let Some(state) = self.clients.get_mut(&client)
            && tick > state.acked_tick
        {
            state.acked_tick = tick;
        }
    }

    fn handle_tick_ack(&mut self, current: Ticks, client: ClientHandle, tick: Ticks) {
        let Some(state) = self.clients.get_mut(&client) else {
            return;
        };
        if tick > current {
            warn!(
                "Client {:?} acked future tick: current={}, got={}",
                client, current, tick
            );
            return;
        }
        if tick > state.acked_tick {
            state.acked_tick = tick;
            debug!("Client {:?} acked tick {}", client, tick);
        }
        // A retransmitted or stale ack (tick <= acked_tick) is silently
        // absorbed — it's not a protocol error, just a duplicate. Still
        // clears `AwaitingResync` because any ack post-snapshot means the
        // client has applied the snapshot and is back in sync.
        if state.sync_state == ClientSyncState::AwaitingResync {
            info!("Client {:?} resynced at tick {}", client, tick);
            state.sync_state = ClientSyncState::Healthy;
            state.resync_sent_at = None;
        }
    }
}

impl<'a> ServerView<'a> {
    /// Constructs a `ServerView` from disjoint borrows. Used by
    /// `DedicatedServer::view_mut` and by `factory-host::ListenHost` to drive
    /// the authoritative tick path against a universe borrowed from an external
    /// `SimHost`.
    pub fn new(universe: &'a mut Universe, server: &'a mut ServerSubsystem) -> Self {
        Self { universe, server }
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ServerInput) -> Vec<ServerOutput> {
        match input {
            ServerInput::ClientTickAck { client, tick } => {
                let current = self.universe.current_tick();
                self.server.handle_tick_ack(current, client, tick);
                vec![]
            }
            ServerInput::ClientDisconnected { client } => {
                self.server.clients.remove(&client);
                info!("Client {:?} disconnected", client);
                vec![]
            }
            ServerInput::AssignClient { client, worlds } => {
                handle_assign_client_impl(self.universe, self.server, client, worlds)
            }
            ServerInput::ClientMutation { client, request } => {
                handle_client_mutation_impl(self.universe, self.server, client, request)
            }
            ServerInput::ClientPowerTopology { client, request } => {
                handle_client_power_topology_impl(self.universe, self.server, client, request)
            }
            ServerInput::ClientRequestResync {
                client,
                world: _,
                at_tick,
                local_checksum,
            } => handle_client_request_resync_impl(
                self.universe,
                self.server,
                client,
                at_tick,
                local_checksum,
            ),
        }
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    ///
    /// `cache_sink` fires with `(segment_id, &commit)` for every successful
    /// per-segment `CommitResult` produced during mutation application,
    /// before `id_mappings` / `item_loss` are extracted. This is the ONLY
    /// hook that sees the full `CommitResult` (including `recipe_changes`
    /// and `belt_modifications`, which are otherwise dropped on the floor
    /// on the dedicated-server path). `ListenHost` will route this sink
    /// into client-side cache sync; `DedicatedServer` passes a no-op.
    ///
    /// The sink only covers *structural* mutations. Per-tick simulation
    /// state transitions produced by `Universe::run()` do NOT go through the
    /// sink — they're observed by the client's `post_tick_sync` path,
    /// which reads post-tick universe state directly. This split is
    /// intentional: `CommitResult` describes structural changes only,
    /// so feeding simulation deltas through the same pipe would conflate
    /// two very different kinds of update.
    pub fn try_tick(
        &mut self,
        cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
        power_sink: &mut dyn FnMut(WorldId, &[FactoryRef]),
    ) -> Vec<ServerOutput> {
        if !self.server.all_clients_ready(self.universe) {
            debug!(
                "Waiting for client acks before tick {}",
                self.universe.current_tick() + 1
            );
            return vec![];
        }
        execute_tick_impl(self.universe, self.server, cache_sink, power_sink)
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    ///
    /// See [`try_tick`](Self::try_tick) for `cache_sink` semantics.
    /// `power_sink` is the parallel surface for power-topology apply
    /// affected factories: it fires once per applied `PowerTopologyRequest`
    /// with `(world_id, &affected_factories)`. `DedicatedServer` passes a
    /// no-op; `ListenHost` routes this into client-side factory-cache sync.
    pub fn force_tick(
        &mut self,
        cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
        power_sink: &mut dyn FnMut(WorldId, &[FactoryRef]),
    ) -> Vec<ServerOutput> {
        execute_tick_impl(self.universe, self.server, cache_sink, power_sink)
    }
}

/// Builds a `UniverseSnapshot` + the subset of pending mutations that belong
/// to `segments`. Shared between initial-assign (`handle_assign_client_impl`)
/// and client-initiated resync (`handle_client_request_resync_impl`).
fn build_snapshot_and_pending_mutations(
    universe: &Universe,
    server: &ServerSubsystem,
    segments: &[SegmentId],
    worlds: &[WorldId],
) -> (
    factory_core::world::UniverseSnapshot,
    Vec<MutationScheduled>,
    Vec<PowerTopologyScheduled>,
) {
    let snapshot = universe.snapshot();
    let segment_set: std::collections::HashSet<SegmentId> = segments.iter().copied().collect();
    let world_set: std::collections::HashSet<WorldId> = worlds.iter().copied().collect();
    let pending_mutations: Vec<MutationScheduled> = server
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
    let pending_power_topology: Vec<PowerTopologyScheduled> = server
        .pending_power_topology
        .iter()
        .flat_map(|(_, reqs)| reqs.iter())
        .filter(|r| world_set.contains(&r.world_id))
        .map(|r| PowerTopologyScheduled {
            request_id: r.request_id,
            world_id: r.world_id,
            ops: r.ops.clone(),
            op_metadata: r.op_metadata.clone(),
            accepted_at_tick: r.accepted_at_tick,
            apply_at_tick: r.apply_at_tick,
            commit_mode: r.commit_mode,
        })
        .collect();
    (snapshot, pending_mutations, pending_power_topology)
}

/// Free-function helper: assign a client and produce the welcome + snapshot outputs.
fn handle_assign_client_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    worlds: Vec<WorldId>,
) -> Vec<ServerOutput> {
    if client == LISTEN_HOST_LOCAL_CLIENT {
        warn!(
            "Refusing AssignClient for reserved handle {:?}; \
             use ListenHost::add_segment to manage the local client's segments",
            client
        );
        return vec![ServerOutput::DisconnectClient {
            client,
            reason: "AssignClient on reserved LISTEN_HOST_LOCAL_CLIENT handle".to_string(),
        }];
    }

    // Resolve worlds → segments
    let segments: Vec<SegmentId> = worlds
        .iter()
        .flat_map(|&world_id| {
            universe
                .world(world_id)
                .map(|w| w.segments().collect::<Vec<_>>())
                .unwrap_or_default()
        })
        .collect();

    let current = universe.current_tick();

    info!(
        "Client {:?} assigned {} worlds ({} segments)",
        client,
        worlds.len(),
        segments.len()
    );

    server.clients.insert(
        client,
        ClientState {
            assigned_worlds: worlds.clone(),
            assigned_segments: segments.clone(),
            acked_tick: current,
            sync_state: ClientSyncState::Healthy,
            resync_sent_at: None,
        },
    );

    let (snapshot, pending_mutations, pending_power_topology) =
        build_snapshot_and_pending_mutations(universe, server, &segments, &worlds);

    vec![
        ServerOutput::SendWelcome {
            client,
            assigned_segments: segments,
            initial_tick: current,
        },
        ServerOutput::SendUniverseSnapshot {
            client,
            snapshot: Box::new(snapshot),
            pending_mutations,
            pending_power_topology,
        },
    ]
}

/// Free-function helper: handle a [`ServerInput::ClientRequestResync`].
///
/// Ships a fresh `UniverseSnapshot` for the client's assigned segments plus
/// the subset of `pending_mutations` that target those segments, and
/// marks the client [`ClientSyncState::AwaitingResync`]. The next ack
/// from the client clears the flag (handled in
/// [`ServerSubsystem::handle_tick_ack`]); if the client never acks,
/// [`check_client_drift_impl`] disconnects it after [`RESYNC_TIMEOUT`].
///
/// Requests from clients already in `AwaitingResync` are rate-limited:
/// we do not ship another snapshot until the current one is acked or
/// times out. Requests from unknown clients are dropped with a warning.
fn handle_client_request_resync_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    at_tick: Ticks,
    local_checksum: u64,
) -> Vec<ServerOutput> {
    let current = universe.current_tick();
    let Some(state) = server.clients.get(&client) else {
        warn!(
            "Resync request from unknown client {:?} (at_tick={}, checksum={:016x})",
            client, at_tick, local_checksum
        );
        return vec![];
    };

    if state.sync_state == ClientSyncState::AwaitingResync {
        debug!(
            "Client {:?} already AwaitingResync; dropping duplicate resync request \
             (at_tick={}, checksum={:016x})",
            client, at_tick, local_checksum
        );
        return vec![];
    }

    // Listen-host's in-process local client shares memory with the
    // server, so its checksum always matches and a "resync" is
    // meaningless — building a UniverseSnapshot just to throw it away in
    // the loopback translator is pure waste. Short-circuit: log and
    // return empty. Tests that exercise the resync protocol should use
    // a real remote ClientHandle via the `server_view()` escape hatch.
    if client == LISTEN_HOST_LOCAL_CLIENT {
        debug!("Ignoring resync request from listen-host local client (shared memory)");
        return vec![];
    }

    let assigned_segments = state.assigned_segments.clone();
    let assigned_worlds = state.assigned_worlds.clone();
    let (snapshot, pending_mutations, pending_power_topology) =
        build_snapshot_and_pending_mutations(
            universe,
            server,
            &assigned_segments,
            &assigned_worlds,
        );

    // Log after building the snapshot so we can hash the already-serialised
    // bytes cheaply, rather than calling state_hash() (which does a second
    // full snapshot + xxh3) just for a log line.
    warn!(
        "Client {:?} requested resync: client_tick={}, client_checksum={:016x}, \
         server_tick={}",
        client, at_tick, local_checksum, current,
    );

    // Transition to AwaitingResync after the snapshot is built.
    let state = server
        .clients
        .get_mut(&client)
        .expect("existence rechecked");
    state.sync_state = ClientSyncState::AwaitingResync;
    state.resync_sent_at = Some(current);

    vec![ServerOutput::SendUniverseSnapshot {
        client,
        snapshot: Box::new(snapshot),
        pending_mutations,
        pending_power_topology,
    }]
}

/// Free-function helper: validate and schedule a client mutation.
fn handle_client_mutation_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    request: MutationRequest,
) -> Vec<ServerOutput> {
    // Check client exists and is assigned to the segment
    let client_state = match server.clients.get(&client) {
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
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: MutationRejected {
                request_id: request.request_id,
                error: MutationErrorKind::SegmentNotAssigned,
            },
        }];
    }

    // Validate wire-ingress generation claims against the current server
    // state. Atomic mode short-circuits on the first stale ref — the batch
    // is all-or-nothing, so one bad ref rejects the whole thing at
    // schedule time. BestEffort mode defers to apply-time per-op
    // validation so partial success is preserved; only a hard failure
    // (missing segment) rejects at schedule time.
    match request.commit_mode {
        CommitMode::Atomic => {
            if let Err(wire_err) =
                validate_wire_ops(universe, request.segment_id, &request.operations)
            {
                return vec![ServerOutput::RejectMutation {
                    client,
                    rejection: MutationRejected {
                        request_id: request.request_id,
                        error: wire_validation_error_to_kind(wire_err, request.segment_id),
                    },
                }];
            }
        }
        CommitMode::BestEffort => {
            if universe.segment(request.segment_id).is_none() {
                return vec![ServerOutput::RejectMutation {
                    client,
                    rejection: MutationRejected {
                        request_id: request.request_id,
                        error: wire_validation_error_to_kind(
                            WireValidationError::SegmentMissing,
                            request.segment_id,
                        ),
                    },
                }];
            }
        }
    }

    // Validate against the projected segment state (current + in-flight mutations).
    // This catches errors at scheduling time so clients never apply mutations
    // that the server would reject.
    if let Err(error) =
        validate_against_projected_state(universe, server, request.segment_id, &request.operations)
    {
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: MutationRejected {
                request_id: request.request_id,
                error,
            },
        }];
    }

    // Schedule the mutation
    let current = universe.current_tick();
    let delay = (server.apply_delay_fn)(&request);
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

    server
        .pending_mutations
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
            originator: client,
        });

    debug!(
        "Mutation request_id={} from {:?} scheduled for tick {} (delay={})",
        scheduled.request_id, client, apply_at_tick, delay
    );

    vec![ServerOutput::BroadcastMutationScheduled(scheduled)]
}

/// Free-function helper: validate and schedule a client power-topology request.
///
/// Mirrors [`handle_client_mutation_impl`] for the world-scoped power-topology
/// wire family. Unlike segment mutations, the request carries `world_id`
/// at the top level; per-op refs in `PowerTopologyOp` name segments
/// where relevant and the server's underlying `WorldMut::*` methods
/// validate cross-world references on apply.
fn handle_client_power_topology_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    request: PowerTopologyRequest,
) -> Vec<ServerOutput> {
    if !server.clients.contains_key(&client) {
        warn!(
            "Power-topology request from unknown client {:?}, request_id={}",
            client, request.request_id
        );
        return vec![];
    }

    let Some(world_ref) = universe.world(request.world_id) else {
        return vec![ServerOutput::RejectPowerTopology {
            client,
            rejection: PowerTopologyRejected {
                request_id: request.request_id,
                error: PowerTopologyErrorKind::WorldNotFound {
                    world_id: request.world_id,
                },
            },
        }];
    };

    // Atomic mode runs through the validator pre-schedule: cross-world,
    // unresolved pending-in-batch, stale-ref / wire-ABA, and existence
    // all fail here, before any op commits. BestEffort skips validation
    // (its contract is "apply what works") so per-op failures still
    // surface via `AppliedPowerTopology::op_failures`.
    if request.commit_mode == CommitMode::Atomic
        && let Err((_op_index, kind)) =
            factory_core::world::validate_power_topology_ops(&world_ref, &request.ops)
    {
        debug!(
            "Atomic power-topology request_id={} rejected pre-schedule: {:?}",
            request.request_id, kind,
        );
        return vec![ServerOutput::RejectPowerTopology {
            client,
            rejection: PowerTopologyRejected {
                request_id: request.request_id,
                error: kind,
            },
        }];
    }
    let current = universe.current_tick();
    let apply_at_tick = current + DEFAULT_APPLY_DELAY;

    let scheduled = PowerTopologyScheduled {
        request_id: request.request_id,
        world_id: request.world_id,
        ops: request.ops.clone(),
        op_metadata: request.op_metadata.clone(),
        accepted_at_tick: current,
        apply_at_tick,
        commit_mode: request.commit_mode,
    };

    server
        .pending_power_topology
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledPowerTopology {
            request_id: request.request_id,
            world_id: request.world_id,
            ops: request.ops,
            op_metadata: request.op_metadata,
            accepted_at_tick: current,
            apply_at_tick,
            commit_mode: request.commit_mode,
            originator: client,
        });

    debug!(
        "Power-topology request_id={} from {:?} scheduled for tick {} (world {:?})",
        scheduled.request_id, client, apply_at_tick, scheduled.world_id,
    );

    vec![ServerOutput::BroadcastPowerTopologyScheduled(scheduled)]
}

/// Outcome of the apply-pending-power-topology pass. Mirrors
/// [`AppliedMutationsOutcome`] for the power-topology wire family: every
/// successfully applied request (or best-effort request with per-op
/// failures) is broadcast in `SendTick.power_topology_applied`; every
/// *atomic* request whose apply produced failures is routed back to its
/// submitter as a targeted [`ServerOutput::RejectPowerTopology`] instead.
///
/// Note: Phase 7 does not implement true atomic rollback ([follow-up #3]).
/// Atomic apply-time failures leave the world in a partially-mutated state
/// whose prefix of ops (those that succeeded before the failing op) has
/// already committed. The rejection gives the originator a clear
/// "your request was not fully applied" signal; a client-side "refetch
/// world state" is the recovery path until rollback lands.
struct AppliedPowerTopologyOutcome {
    applied: Vec<AppliedPowerTopology>,
    rejections: Vec<ServerOutput>,
    affected_factories: Vec<FactoryRef>,
}

/// Apply all power-topology requests scheduled for the current tick
/// (before `universe.run()`). Sibling to `apply_pending_mutations_impl`.
///
/// `power_sink` fires once per successfully-applied request with
/// `(world_id, &affected_factories)`. Listen-host wires this into its
/// client-side factory-cache sync so an observed factory's
/// `power_satisfaction` reflects the post-apply state on the same tick
/// as the server (the cache-sink parallel surface mentioned in the
/// Phase 7 handoff).
fn apply_pending_power_topology_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    power_sink: &mut dyn FnMut(WorldId, &[FactoryRef]),
) -> AppliedPowerTopologyOutcome {
    let apply_tick = universe.current_tick() + 1;

    let requests = match server.pending_power_topology.remove(&apply_tick) {
        Some(r) => r,
        None => {
            return AppliedPowerTopologyOutcome {
                applied: vec![],
                rejections: vec![],
                affected_factories: vec![],
            };
        }
    };

    let mut applied = Vec::with_capacity(requests.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();
    let mut all_affected: Vec<FactoryRef> = Vec::new();

    for req in requests {
        // World may have been removed between schedule and apply (worlds
        // are declared non-removable today, but the defensive check costs
        // nothing and protects against future world-removal without a
        // pipeline rewrite).
        if universe.world(req.world_id).is_none() {
            warn!(
                "Power-topology request_id={} scheduled for missing world {:?} at tick {}",
                req.request_id, req.world_id, apply_tick,
            );
            continue;
        }

        // Apply-time validator pass for Atomic requests: catches multi-
        // client races where another request applied earlier this tick
        // invalidated a ref that validated cleanly at ingress.
        if req.commit_mode == CommitMode::Atomic {
            let world_ref = universe
                .world(req.world_id)
                .expect("world liveness rechecked above");
            if let Err((_op_index, kind)) =
                factory_core::world::validate_power_topology_ops(&world_ref, &req.ops)
            {
                debug!(
                    "Atomic power-topology request_id={} rejected pre-apply (race): {:?}",
                    req.request_id, kind,
                );
                rejections.push(ServerOutput::RejectPowerTopology {
                    client: req.originator,
                    rejection: PowerTopologyRejected {
                        request_id: req.request_id,
                        error: kind,
                    },
                });
                continue;
            }
        }

        let mut world_mut = universe
            .world_mut(req.world_id)
            .expect("world liveness rechecked above");
        let result = apply_power_topology_ops(&mut world_mut, &req.ops);
        let op_failures = result.op_failures;
        if !result.affected_factories.is_empty() {
            power_sink(req.world_id, &result.affected_factories);
        }
        all_affected.extend(result.affected_factories.iter().copied());

        // Atomic apply-time failures (only reachable via multi-client
        // races inside a single tick, since `validate_power_topology_ops`
        // rejects ingress-side) route back to the originator as a
        // targeted rejection carrying the typed error.
        if req.commit_mode == CommitMode::Atomic && !op_failures.is_empty() {
            let (first_op_index, first_failure) = &op_failures[0];
            debug!(
                "Atomic power-topology request_id={} on world {:?} rejected at tick {} \
                 (op_index={}, error={:?})",
                req.request_id, req.world_id, apply_tick, first_op_index, first_failure,
            );
            rejections.push(ServerOutput::RejectPowerTopology {
                client: req.originator,
                rejection: PowerTopologyRejected {
                    request_id: req.request_id,
                    error: first_failure.clone(),
                },
            });
            continue;
        }

        debug!(
            "Applied power-topology request_id={} on world {:?} at tick {} ({} failures)",
            req.request_id,
            req.world_id,
            apply_tick,
            op_failures.len(),
        );

        applied.push(AppliedPowerTopology {
            request_id: req.request_id,
            world_id: req.world_id,
            ops: req.ops,
            op_metadata: req.op_metadata,
            id_mappings: result.id_mappings,
            op_failures,
        });
    }

    AppliedPowerTopologyOutcome {
        applied,
        rejections,
        affected_factories: all_affected,
    }
}

/// Free-function helper: run one simulation tick and collect outputs.
///
/// Threads `cache_sink` down through mutation application so listen-mode can
/// observe every successful commit before its metadata is dropped.
fn execute_tick_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
    power_sink: &mut dyn FnMut(WorldId, &[FactoryRef]),
) -> Vec<ServerOutput> {
    // Apply pending mutations before running the simulation
    let AppliedMutationsOutcome {
        applied,
        rejections: apply_rejections,
    } = apply_pending_mutations_impl(universe, server, cache_sink);

    // Apply pending power-topology requests in the same pre-tick slot so
    // both wire families observe a deterministic apply order across
    // server + all clients. Segment mutations first, then power topology:
    // connects/disconnects can reach factories that a segment mutation
    // just added, but not the reverse.
    let AppliedPowerTopologyOutcome {
        applied: power_topology_applied,
        rejections: power_topology_rejections,
        affected_factories: _affected_factories,
    } = apply_pending_power_topology_impl(universe, server, power_sink);

    // Run the simulation
    universe.run();
    let current = universe.current_tick();

    // Build outputs
    let mut outputs = Vec::with_capacity(server.clients.len() + 1);

    // Compute per-World checksums once per cadence tick. Off-cadence ticks
    // send an empty slice (clients skip comparison). Wrapped in `Arc<[_]>` so
    // all clients share the same allocation this tick.
    let world_checksums: Arc<[(WorldId, u64)]> =
        if current.is_multiple_of(factory_core::CHECKSUM_INTERVAL_TICKS) {
            // For now, single default world — hash the full universe state.
            // Per-world hashing lands with gh #93.
            Arc::from([(universe.sole_world().unwrap(), universe.state_hash())])
        } else {
            Arc::from([])
        };

    // SendTick for each client
    for (&client, state) in &server.clients {
        let incoming_flights = collect_incoming_flights(&state.assigned_segments);

        outputs.push(ServerOutput::SendTick {
            client,
            tick: current,
            incoming_flights,
            mutations_applied: applied.clone(),
            power_topology_applied: power_topology_applied.clone(),
            world_checksums: Arc::clone(&world_checksums),
        });
    }

    // Apply-time mutation rejections (one per originating client).
    outputs.extend(apply_rejections);
    // Apply-time power-topology rejections (atomic-mode apply failures).
    outputs.extend(power_topology_rejections);

    // Drift detection — check after building tick outputs
    let drift_outputs = check_client_drift_impl(universe, server, current);
    outputs.extend(drift_outputs);

    // TickCompleted event
    outputs.push(ServerOutput::TickCompleted { tick: current });

    debug!("Tick {} complete", current);
    outputs
}

/// Outcome of the apply-pending-mutations pass: every successfully applied
/// mutation is broadcast in `SendTick.mutations_applied`; every apply-time
/// failure is routed back to its submitter as a `RejectMutation`.
///
/// Apply-time failures happen when two clients' requests race: both pass
/// schedule-time `validate_wire_ops`, but one's apply mutates state that
/// invalidates the other's generation claims. The double-validation pass
/// inside `apply_single_mutation_*` catches this — it is expected
/// behaviour, not a bug.
struct AppliedMutationsOutcome {
    applied: Vec<AppliedMutation>,
    rejections: Vec<ServerOutput>,
}

/// Apply all mutations scheduled for the current tick (before universe.run()).
fn apply_pending_mutations_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
) -> AppliedMutationsOutcome {
    // Mutations are keyed by apply_at_tick = accepted_at_tick + delay.
    // current_tick() is the tick *about* to run (universe.run() increments it afterward).
    // A mutation with apply_at_tick = N is applied here before universe.run() completes
    // tick N-1, taking effect before tick N runs and reported in SendTick { tick: N }.
    let apply_tick = universe.current_tick() + 1;

    let mutations = match server.pending_mutations.remove(&apply_tick) {
        Some(m) => m,
        None => {
            return AppliedMutationsOutcome {
                applied: vec![],
                rejections: vec![],
            };
        }
    };

    let mut applied = Vec::with_capacity(mutations.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for mutation in mutations {
        let result = apply_single_mutation(universe, &mutation, cache_sink);

        match result {
            Ok(applied_mutation) => {
                debug!(
                    "Applied mutation request_id={} on segment {:?} at tick {}",
                    mutation.request_id, mutation.segment_id, apply_tick
                );
                applied.push(applied_mutation);
            }
            Err(error_kind) => {
                // Expected path: apply-time validation caught a race between
                // two in-flight mutations, or the target segment was removed
                // after scheduling. Route back to the originating client as
                // a structured `MutationRejected` (mirrors schedule-time
                // rejection); non-originators receive nothing.
                debug!(
                    "Scheduled mutation request_id={} rejected at apply time: {:?}",
                    mutation.request_id, error_kind
                );
                rejections.push(ServerOutput::RejectMutation {
                    client: mutation.originator,
                    rejection: MutationRejected {
                        request_id: mutation.request_id,
                        error: error_kind,
                    },
                });
            }
        }
    }

    AppliedMutationsOutcome {
        applied,
        rejections,
    }
}

fn apply_single_mutation(
    universe: &mut Universe,
    mutation: &ScheduledMutation,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
) -> Result<AppliedMutation, MutationErrorKind> {
    match mutation.commit_mode {
        CommitMode::Atomic => apply_single_mutation_atomic(universe, mutation, cache_sink),
        CommitMode::BestEffort => apply_single_mutation_best_effort(universe, mutation, cache_sink),
    }
}

fn apply_single_mutation_atomic(
    universe: &mut Universe,
    mutation: &ScheduledMutation,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
) -> Result<AppliedMutation, MutationErrorKind> {
    if let Err(err) = validate_wire_ops(universe, mutation.segment_id, &mutation.operations) {
        return Err(wire_validation_error_to_kind(err, mutation.segment_id));
    }
    let result = universe.mutate_segment(mutation.segment_id, |m| {
        apply_ops_to_mutation(m, &mutation.operations);
    });

    match result {
        Some(Ok(commit_result)) => {
            // Fire the sink before extracting id_mappings/item_loss so listen-mode
            // sees the full CommitResult (including recipe_changes and belt_modifications).
            cache_sink(mutation.segment_id, &commit_result);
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
    universe: &mut Universe,
    mutation: &ScheduledMutation,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
) -> Result<AppliedMutation, MutationErrorKind> {
    // Collect per-op wire-validation failures instead of short-circuiting:
    // BestEffort's contract is to apply what succeeds and report per-op
    // failures. A single stale ref must not abort the whole batch.
    let wire_failures =
        collect_wire_validation_failures(universe, mutation.segment_id, &mutation.operations);

    // `SegmentMissing` is not a per-op failure; it aborts regardless.
    if wire_failures
        .iter()
        .any(|e| matches!(e, WireValidationError::SegmentMissing))
    {
        return Err(wire_validation_error_to_kind(
            WireValidationError::SegmentMissing,
            mutation.segment_id,
        ));
    }

    // Build the set of op indices that failed wire validation — they
    // must not reach the builder (passing them through would drop the
    // generation claim and potentially apply the op to a reused slot).
    let stale_op_indices: std::collections::HashSet<usize> = wire_failures
        .iter()
        .filter_map(|e| match e {
            WireValidationError::StaleRef { op_index, .. } => Some(op_index),
            WireValidationError::SegmentMissing => None,
        })
        .copied()
        .collect();

    // Filter ops to just the non-stale ones. The wire IR's pending
    // numbering is by kind (`PendingFactoryId(N)` = N-th `AddFactory`), and
    // stale refs can only hit non-add ops (`Existing*` never appears on
    // adds), so filtering doesn't shift pending IDs.
    let effective_ops: Vec<MutationOp> = mutation
        .operations
        .iter()
        .enumerate()
        .filter(|(i, _)| !stale_op_indices.contains(i))
        .map(|(_, op)| op.clone())
        .collect();

    let result = universe.mutate_segment_best_effort(mutation.segment_id, |m| {
        apply_ops_to_mutation(m, &effective_ops);
    });

    match result {
        Some(best_effort) => {
            // Fire the sink before extracting id_mappings/item_loss.
            cache_sink(mutation.segment_id, &best_effort.result);
            let id_mappings = build_id_mappings(&best_effort.result);
            // Collect per-op failures from both sources: wire-validation
            // stale refs (pre-pass) and builder-time commit failures
            // (direct errors + dependency cascades).
            let mut operation_failures: Vec<(u32, OperationFailureInfo)> = wire_failures
                .iter()
                .filter_map(|e| match e {
                    WireValidationError::StaleRef {
                        op_index,
                        kind,
                        error,
                    } => Some((
                        *op_index as u32,
                        OperationFailureInfo {
                            reason: format!("stale {kind:?} ref: {error:?}"),
                            is_dependency_failure: false,
                        },
                    )),
                    WireValidationError::SegmentMissing => None,
                })
                .collect();
            operation_failures.extend(best_effort.failures.iter().map(|(idx, failure)| {
                (
                    *idx as u32,
                    OperationFailureInfo {
                        reason: failure.error.to_string(),
                        is_dependency_failure: failure.kind
                            == factory_core::world::FailureKind::DependencyFailed,
                    },
                )
            }));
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

fn collect_incoming_flights(_segments: &[SegmentId]) -> Vec<DroneFlightSchedule> {
    // TODO: Collect cross-segment drone flights destined for these segments
    vec![]
}

/// Liveness enforcement: check all clients against [`LIVENESS_TIMEOUT_TICKS`]
/// and [`RESYNC_TIMEOUT`], emit `DisconnectClient` for those that have
/// gone silent. No speculative resync — resync is strictly client-initiated
/// via [`ServerInput::ClientRequestResync`].
fn check_client_drift_impl(
    _universe: &Universe,
    server: &mut ServerSubsystem,
    current: Ticks,
) -> Vec<ServerOutput> {
    let mut outputs = Vec::new();

    for (&handle, state) in &server.clients {
        let drift = current.saturating_sub(state.acked_tick);
        match state.sync_state {
            ClientSyncState::Healthy => {
                if drift > LIVENESS_TIMEOUT_TICKS {
                    warn!(
                        "Client {:?} silent for {} ticks, exceeding liveness timeout {}; \
                         disconnecting",
                        handle, drift, LIVENESS_TIMEOUT_TICKS
                    );
                    outputs.push(ServerOutput::DisconnectClient {
                        client: handle,
                        reason: format!(
                            "liveness timeout: no ack within {} ticks",
                            LIVENESS_TIMEOUT_TICKS
                        ),
                    });
                }
            }
            ClientSyncState::AwaitingResync => {
                if let Some(sent_at) = state.resync_sent_at
                    && current.saturating_sub(sent_at) > RESYNC_TIMEOUT
                {
                    warn!(
                        "Client {:?} failed to ack resync snapshot within {} ticks, \
                         disconnecting",
                        handle, RESYNC_TIMEOUT
                    );
                    outputs.push(ServerOutput::DisconnectClient {
                        client: handle,
                        reason: format!("resync timeout: no ack within {} ticks", RESYNC_TIMEOUT),
                    });
                }
            }
        }
    }

    // Remove timed-out clients so `DisconnectClient` is not re-emitted each tick.
    // The transport layer may also send `ClientDisconnected` (which is idempotent).
    for output in &outputs {
        if let ServerOutput::DisconnectClient { client, .. } = output {
            server.clients.remove(client);
        }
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
    universe: &Universe,
    server: &ServerSubsystem,
    segment_id: SegmentId,
    new_ops: &[MutationOp],
) -> Result<(), MutationErrorKind> {
    // Clone the current segment — Segment derives Clone, so this is safe and correct.
    let segment_arc = match universe.segment(segment_id) {
        Some(arc) => arc,
        None => {
            return Err(MutationErrorKind::NodeNotFound {
                description: format!("segment {:?} not found", segment_id),
            });
        }
    };
    let mut segment = segment_arc.lock().expect("segment lock poisoned").clone();
    let registry = universe.slot_limit_registry();

    // Apply all pending mutations for this segment in tick order to build the
    // projected state that will exist when the new mutation is applied.
    // If a pending mutation itself fails on the clone (segment unchanged), we continue
    // — this matches what happens at apply time (atomic, all-or-nothing commit).
    for pending in server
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

/// Build `IdMappings` from a `CommitResult`, pairing each real id with the
/// generation the sidecar held at allocation time.
///
/// Missing generations (shouldn't happen post-Phase 3 but defensive) fall
/// back to 0 so a client that never reused the slot still validates.
fn build_id_mappings(result: &CommitResult) -> IdMappings {
    // Every pending id in a `{kind}_id_map` must have a matching entry in
    // `{kind}_generations`, populated in the same `add_*_to_segment`
    // helper. A missing entry is a bug — it produces wire `IdMappings` with
    // `generation = 0` that clients would then cite in subsequent wire
    // ops, defeating ABA validation the moment the slot is reused. Loud
    // panic so the test suite catches drift; defensive `unwrap_or(0)` was
    // the silent failure mode.
    const MISSING_GEN: &str = "pending id in id_map has no matching generations entry";
    IdMappings {
        factories: result
            .factory_id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = *result.factory_generations.get(pending).expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        storages: result
            .storage_id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = *result.storage_generations.get(pending).expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        routers: result
            .router_id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = *result.router_generations.get(pending).expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        belts: result
            .belt_id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = *result.belt_generations.get(pending).expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        stations: result
            .station_id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = *result.station_generations.get(pending).expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        fluid_nodes: result
            .fluid_node_id_map
            .iter()
            .map(|(pending, actual)| {
                // Fluid nodes: no per-slot sidecar yet; the
                // `fluid_node_generations` value is always 0 today. The
                // `expect` still fires if a future code path forgets to
                // populate the parallel map (same invariant as other kinds).
                let generation = *result
                    .fluid_node_generations
                    .get(pending)
                    .expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        fluid_tanks: result
            .fluid_tank_id_map
            .iter()
            .map(|(pending, actual)| {
                // Fluid tanks: first fluid-kind id map with a real
                // per-slot sidecar (`FluidTankArrays.generations`). Clients
                // cite this generation on subsequent wire ops that reference
                // the tank — `validate_wire_ops` checks it via
                // `Universe::validate_fluid_tank_ref`.
                let generation = *result
                    .fluid_tank_generations
                    .get(pending)
                    .expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
        fluid_sources: result
            .fluid_source_id_map
            .iter()
            .map(|(pending, actual)| {
                // Passive fluid sources: second fluid-kind id map with a
                // real sidecar (`PassiveFluidSourceArrays.generations`).
                // Consumed by `{Remove,Attach,Detach}PassiveFluidSource`
                // via `Universe::validate_passive_fluid_source_ref`.
                let generation = *result
                    .fluid_source_generations
                    .get(pending)
                    .expect(MISSING_GEN);
                (pending.0, *actual, generation)
            })
            .collect(),
    }
}

/// Convert a `MutationError` from factory-core into a protocol `MutationErrorKind`.
fn mutation_error_to_kind(err: MutationError) -> MutationErrorKind {
    MutationErrorKind::MutationFailed {
        reason: err.to_string(),
    }
}

/// Convert a wire-validation failure into a protocol `MutationErrorKind`.
fn wire_validation_error_to_kind(
    err: WireValidationError,
    segment_id: SegmentId,
) -> MutationErrorKind {
    match err {
        WireValidationError::SegmentMissing => MutationErrorKind::NodeNotFound {
            description: format!("segment {:?} not found", segment_id),
        },
        WireValidationError::StaleRef {
            op_index,
            kind,
            error:
                WireStaleRefDetail::Mismatch {
                    claimed_generation,
                    current_generation,
                },
        } => MutationErrorKind::StaleReference {
            op_index: op_index as u32,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: Some(current_generation),
        },
        WireValidationError::StaleRef {
            op_index,
            kind,
            error: WireStaleRefDetail::NotFound { claimed_generation },
        } => MutationErrorKind::StaleReference {
            op_index: op_index as u32,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::SlotLimitConfig;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::StorageSpec;
    use factory_types::SlotLimitConfigId;

    fn setup_with_segment() -> (DedicatedServer, SegmentId, SlotLimitConfigId) {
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

        let mut subsystem = DedicatedServer::new(universe);

        // Assign client 1 to this segment
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        (subsystem, segment_id, cfg)
    }

    // =========================================================================
    // Existing Tests (updated for new SendTick fields)
    // =========================================================================

    #[test]
    fn new_subsystem_starts_at_tick_zero() {
        let subsystem = DedicatedServer::empty();
        assert_eq!(subsystem.current_tick(), 0);
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn all_clients_ready_with_no_clients() {
        let subsystem = DedicatedServer::empty();
        assert!(subsystem.all_clients_ready());
    }

    #[test]
    fn assign_client_produces_welcome_and_snapshot() {
        let mut universe = Universe::new_sequential();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        universe
            .add_segment(
                universe.sole_world().unwrap(),
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, universe.sole_world().unwrap()),
            )
            .unwrap();
        let mut subsystem = DedicatedServer::new(universe);
        let outputs = subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        assert_eq!(outputs.len(), 2);
        match &outputs[0] {
            ServerOutput::SendWelcome {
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
            ServerOutput::SendUniverseSnapshot {
                client,
                snapshot,
                pending_mutations,
                pending_power_topology,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(snapshot.current_tick, 0);
                assert!(pending_mutations.is_empty());
                assert!(pending_power_topology.is_empty());
            }
            _ => panic!("Expected SendUniverseSnapshot"),
        }
    }

    #[test]
    fn try_tick_waits_for_ack() {
        let mut subsystem = DedicatedServer::empty();

        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());

        let outputs = subsystem.try_tick();
        assert!(outputs.is_empty());

        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });
        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn force_tick_ignores_acks() {
        let mut subsystem = DedicatedServer::empty();

        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        subsystem.force_tick();

        let outputs = subsystem.force_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn client_disconnect_removes_state() {
        let mut subsystem = DedicatedServer::empty();

        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });
        assert_eq!(subsystem.client_count(), 1);

        subsystem.process(ServerInput::ClientDisconnected {
            client: ClientHandle(1),
        });
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn tick_produces_outputs_for_each_client() {
        let mut subsystem = DedicatedServer::empty();

        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(2),
            worlds: vec![factory_types::WorldId(0)],
        });

        let outputs = subsystem.try_tick();

        assert_eq!(outputs.len(), 3);
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ServerOutput::TickCompleted { .. }))
        );
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ServerOutput::SendTick { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn client_segments_returns_assigned() {
        let mut universe = Universe::new_sequential();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg0 = universe
            .add_segment(
                universe.sole_world().unwrap(),
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, universe.sole_world().unwrap()),
            )
            .unwrap();
        let seg1 = universe
            .add_segment(
                universe.sole_world().unwrap(),
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, universe.sole_world().unwrap()),
            )
            .unwrap();
        let segments = vec![seg0, seg1];
        let mut subsystem = DedicatedServer::new(universe);
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        assert_eq!(
            subsystem.client_segments(ClientHandle(1)),
            Some(segments.as_slice())
        );
        assert_eq!(subsystem.client_segments(ClientHandle(99)), None);
    }

    #[test]
    fn clients_iterator() {
        let mut subsystem = DedicatedServer::empty();

        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(2),
            worlds: vec![factory_types::WorldId(0)],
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
        let mut subsystem = DedicatedServer::empty();
        let outputs = subsystem.process(ServerInput::ClientMutation {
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
        let mut subsystem = DedicatedServer::empty();
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        let outputs = subsystem.process(ServerInput::ClientMutation {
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
            ServerOutput::RejectMutation { client, rejection } => {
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
        let mut universe = Universe::new_sequential();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        universe
            .add_segment(
                universe.sole_world().unwrap(),
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, universe.sole_world().unwrap()),
            )
            .unwrap();
        let mut subsystem = DedicatedServer::new(universe);
        // Client is assigned the default world (has seg 0), but mutates seg 42
        let seg = SegmentId::new(42, 0);
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });

        let outputs = subsystem.process(ServerInput::ClientMutation {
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
            ServerOutput::RejectMutation { rejection, .. }
            if matches!(rejection.error, MutationErrorKind::SegmentNotAssigned)
        ));
    }

    #[test]
    fn valid_mutation_produces_broadcast() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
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
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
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
        subsystem.process(ServerInput::ClientMutation {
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
                .universe()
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
                .universe()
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
            .find(|o| matches!(o, ServerOutput::SendTick { .. }))
            .unwrap();
        match send_tick {
            ServerOutput::SendTick {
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
    fn cache_sink_fires_on_successful_commit_with_full_result() {
        // The sink exists so that listen-host mode can observe the full
        // CommitResult (recipe_changes / belt_modifications / id_mappings)
        // before it's partially extracted into AppliedMutation and dropped.
        // On the dedicated-server path the sink is a no-op, so this test is
        // the only place the wiring is exercised. If this test breaks, Phase 4's
        // ListenHost correctness story breaks with it.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 7,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
                commit_mode: CommitMode::Atomic,
            },
        });

        let mut observed: Vec<(SegmentId, usize)> = Vec::new();
        let mut sink = |sid: SegmentId, commit: &CommitResult| {
            // Record enough of the commit to prove we saw the full struct,
            // not just a pre-extraction subset.
            observed.push((sid, commit.storage_id_map.len()));
        };
        let _outputs = subsystem.view_mut().force_tick(&mut sink, &mut |_, _| {});

        assert_eq!(
            observed.len(),
            1,
            "sink must fire exactly once per successful commit"
        );
        assert_eq!(observed[0].0, segment_id);
        assert_eq!(
            observed[0].1, 1,
            "sink observed CommitResult must carry the full storage_id_map (not pre-extracted)"
        );
    }

    #[test]
    fn cache_sink_does_not_fire_when_no_mutations_scheduled() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();

        let mut fire_count = 0usize;
        let mut sink = |_: SegmentId, _: &CommitResult| {
            fire_count += 1;
        };
        let _outputs = subsystem.view_mut().force_tick(&mut sink, &mut |_, _| {});

        assert_eq!(fire_count, 0);
    }

    #[test]
    fn no_mutations_applied_when_none_scheduled() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.force_tick();
        let send_tick = outputs
            .iter()
            .find(|o| matches!(o, ServerOutput::SendTick { .. }))
            .unwrap();
        match send_tick {
            ServerOutput::SendTick {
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

        subsystem.process(ServerInput::ClientMutation {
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
        subsystem.process(ServerInput::ClientMutation {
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
        subsystem.process(ServerInput::ClientMutation {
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
                .universe()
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

        subsystem.process(ServerInput::ClientMutation {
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

    fn get_applied_mutations(outputs: &[ServerOutput]) -> &[AppliedMutation] {
        for output in outputs {
            if let ServerOutput::SendTick {
                mutations_applied, ..
            } = output
            {
                return mutations_applied;
            }
        }
        &[]
    }
}
