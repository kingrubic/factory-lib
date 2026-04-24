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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use factory_core::world::{CommitResult, Universe, UniverseSnapshot, apply_power_topology_ops};
use factory_protocol::mutation::{
    AppliedMutation, IdMappings, MutationErrorKind, MutationOp, MutationRejected, MutationRequest,
    MutationScheduled, OperationFailureInfo, WireStaleRefDetail, WireValidationError,
    apply_ops_to_mutation, collect_wire_validation_failures,
};
use factory_protocol::power_topology::{
    AppliedPowerTopology, PowerTopologyErrorKind, PowerTopologyOp, PowerTopologyRejected,
    PowerTopologyRequest, PowerTopologyScheduled,
};
use factory_protocol::resolver::collect_referenced_handles;
use factory_protocol::{
    CancelScheduledMutation, CancellationReason, ClientId, DroneFlightSchedule, MutationCancelled,
    SERVER_ORIGIN_PREFIX, ScheduledMutationHandle, ScheduledMutationOrigin,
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
    /// Client requests cancellation of a previously submitted scheduled
    /// mutation or power-topology request. The wire-cancel gate in
    /// [`handle_client_cancel_scheduled_impl`] enforces originator
    /// ownership — non-originator / server-origin / unknown handles all
    /// silently drop (see the branch docstrings there for details).
    ClientCancelScheduledMutation {
        client: ClientHandle,
        cancel: CancelScheduledMutation,
    },
    /// Client requests a resync because its locally-computed state hash
    /// diverged from a server-broadcast [`Universe::state_hash`] checksum (or
    /// for any other reason the client considers its local universe
    /// untrustworthy). The server responds with a [`ServerOutput::SendUniverseSnapshot`]
    /// and marks the client [`ClientSyncState::AwaitingResync`] until
    /// the next ack arrives. Snapshot delivery also resets
    /// `acked_tick` to the current tick so the client gets a fresh
    /// [`LIVENESS_TIMEOUT_TICKS`] window to process the snapshot
    /// before the unified drift check fires.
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
        /// Server-assigned [`ScheduledMutationHandle`] prefix. The
        /// transport is responsible for relaying this to the client (via
        /// [`factory_protocol::ServerWelcome::handle_prefix`] on
        /// networked transports, or directly via
        /// `NetworkedClient::set_handle_prefix` for in-process clients)
        /// so the client can compose pre-assigned handles for cross-batch
        /// refs.
        handle_prefix: u32,
    },
    /// Broadcast a scheduled mutation to all clients.
    BroadcastMutationScheduled(MutationScheduled),
    /// Broadcast a scheduled power-topology request to all clients.
    BroadcastPowerTopologyScheduled(PowerTopologyScheduled),
    /// Broadcast a cancellation of a scheduled entry (segment or power-
    /// topology family — handles are unique across both). Clients search
    /// their scheduled queues by handle and drop the matching entry.
    BroadcastMutationCancelled(MutationCancelled),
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
        /// Terminal `IdMappings` for handles that `pending_mutations`
        /// references via `PendingInScheduled { handle, op_index }`.
        /// Without this, a late-join / resync client with a pending
        /// cross-batch ref to a pre-snapshot handle would surface
        /// `UnresolvedHandle` and drop the op while the server (which
        /// still holds the mapping) applies it — a Path A
        /// lockstep divergence. Server scans `pending_mutations` for
        /// cross-batch refs and ships the reachable subset of its
        /// handle index.
        handle_id_mappings: Vec<(ScheduledMutationHandle, IdMappings)>,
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
    /// Stays in this state until the client acks any tick post-snapshot;
    /// if the client fails to ack within [`LIVENESS_TIMEOUT_TICKS`] of
    /// the snapshot send, the unified drift check (which the snapshot
    /// send reset the grace window for via `acked_tick = current`)
    /// disconnects it.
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
    /// Server-assigned [`ScheduledMutationHandle`] prefix. Allocated from
    /// [`ServerSubsystem::next_client_prefix`] at registration time and
    /// never reused within a session. Client-supplied handles must carry
    /// this exact prefix in their top 32 bits or the request is rejected
    /// with `HandleUnauthorized`.
    handle_prefix: u32,
}

/// A mutation that has been accepted and is waiting to be applied.
struct ScheduledMutation {
    /// The exact wire shape that was (or will be) broadcast for this
    /// entry. Server-side storage shares this struct with the wire
    /// output, avoiding a field-by-field duplication between the queue
    /// entry and the `BroadcastMutationScheduled(...)` output. The
    /// broadcast clones `wire` (one `Vec` clone for `operations` +
    /// `operation_metadata`); the stored entry retains its own copy for
    /// the eventual apply.
    wire: MutationScheduled,
    /// Originating client for client-origin entries; carried as `None` for
    /// server-origin. Read by [`ServerSubsystem::find_handle_originator`]
    /// to enforce wire-cancel originator ownership (server-origin handles
    /// are not cancellable from the wire).
    originator: Option<ClientHandle>,
}

/// Result of a non-mutating originator lookup over the handle index.
/// Returned by [`ServerSubsystem::find_handle_originator`] and consumed
/// by the wire-cancel ownership gate in
/// [`handle_client_cancel_scheduled_impl`]. In-process callers
/// ([`ServerSubsystem::cancel_scheduled`]) bypass this lookup — by design
/// they may cancel any handle.
enum HandleLookup {
    /// Handle not present in the scheduled-state slice of the handle
    /// index. Could be never-existed, already drained past
    /// `apply_at_tick`, or terminally transitioned to Applied/Failed.
    /// The wire-cancel path drops these silently (cancel is best-effort).
    NotFound,
    /// Handle was scheduled by the server (no client originator). Wire
    /// cancels for these are silently dropped — server-origin entries are
    /// only cancellable via the in-process
    /// [`ServerSubsystem::cancel_scheduled`] path.
    ServerOrigin,
    /// Handle was scheduled by the named client. The wire-cancel path
    /// forwards to `cancel_scheduled` only when the requester equals this
    /// originator; otherwise the cancel is silently dropped.
    ClientOrigin(ClientHandle),
}

/// Which wire family a handle belongs to. Tagged on every index entry so
/// `cancel_scheduled` can find the right tick-vec to `retain` from in
/// O(1), and so B3's cross-batch-ref resolver knows which mapping shape
/// to read on an `Applied` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandleFamily {
    Segment,
    PowerTopology,
}

/// Per-handle terminal mappings, one of the two shapes depending on
/// which wire family allocated the handle. Read by the B3 cross-batch
/// resolver to project a `PendingInScheduled { handle, op_index }` ref
/// into a concrete `(id, generation)`.
///
/// Variants stored eagerly even though only `Segment` is read pre-B3 —
/// keeping both paths populated avoids a second migration when B3's
/// power-topology cross-batch refs (if added) need them.
#[derive(Debug, Clone)]
#[allow(dead_code)] // Variants consumed by the B3 cross-batch resolver
enum AppliedMappings {
    Segment(IdMappings),
    PowerTopology(factory_core::world::PowerIdMappings),
}

/// Lifecycle state of a [`ScheduledMutationHandle`] in the per-handle
/// index. Allows O(1) lookup for cancel ownership (9a) and for B3
/// cross-batch ref resolution (replaces the O(n) scans over the tick-
/// keyed `BTreeMap<Ticks, Vec<…>>` queues).
#[derive(Debug, Clone)]
enum HandleIndexEntry {
    /// Scheduled and awaiting apply. The tick-vec at `apply_at_tick`
    /// in the appropriate pending queue holds the full wire payload.
    Scheduled {
        family: HandleFamily,
        apply_at_tick: Ticks,
        originator: Option<ClientHandle>,
    },
    /// Apply succeeded. `mappings` carries the pending→real id table
    /// for cross-batch ref resolution. Retained until GC (per the
    /// `Handle index GC` section) so a batch scheduled within the same
    /// ack window can still resolve refs against the handle.
    Applied {
        mappings: AppliedMappings,
        applied_at_tick: Ticks,
        originator: Option<ClientHandle>,
    },
    /// Apply failed or the entry was cancelled. Cross-batch refs against
    /// this handle surface as `UnresolvedHandle` per-op failures at their
    /// own apply time. Retained briefly for the same ack-window GC
    /// policy as `Applied` so the failure is observable.
    Failed {
        applied_at_tick: Ticks,
        originator: Option<ClientHandle>,
    },
}

impl HandleIndexEntry {
    fn originator(&self) -> Option<ClientHandle> {
        match self {
            Self::Scheduled { originator, .. }
            | Self::Applied { originator, .. }
            | Self::Failed { originator, .. } => *originator,
        }
    }

    fn terminal_tick(&self) -> Option<Ticks> {
        match self {
            Self::Scheduled { .. } => None,
            Self::Applied {
                applied_at_tick, ..
            }
            | Self::Failed {
                applied_at_tick, ..
            } => Some(*applied_at_tick),
        }
    }
}

/// A power-topology request that has been accepted and is waiting to be applied.
///
/// `accepted_at_tick` / `apply_at_tick` are reshipped in
/// [`ServerOutput::SendUniverseSnapshot`]'s `pending_power_topology`
/// so a late-joining or resyncing client rehydrates its scheduled queue
/// at the same apply tick as the server.
struct ScheduledPowerTopology {
    /// See [`ScheduledMutation::wire`].
    wire: PowerTopologyScheduled,
    /// See [`ScheduledMutation::originator`]. Same wire-cancel ownership
    /// gate applies to power-topology entries.
    originator: Option<ClientHandle>,
}

/// Alias entry for a client-originated [`ScheduledMutationHandle`] that
/// the upper layer redirected through server-origin scheduling via
/// [`ServerSubsystem::schedule_server_mutation`]'s `handle_bindings` (or
/// the power-topology sibling). Each alias is a single-hop pointer to the
/// authoritative server-origin entry in [`ServerSubsystem::handle_index`];
/// the resolver's [`HandleIndexView`] follows aliases on a direct-lookup
/// miss so `PendingInScheduled { handle }` refs resolve as if the
/// originating client's batch 1 had landed directly.
///
/// Aliases never participate in the main lifecycle enum
/// ([`HandleIndexEntry`]) — all state transitions live on the target —
/// but are swept under three conditions:
///   1. Target GC'd (post-terminal retention window elapses) — see
///      [`ServerSubsystem::gc_handle_index`].
///   2. Target cancelled in-process via
///      [`ServerSubsystem::cancel_scheduled`].
///   3. Bound client disconnects — see
///      [`ServerSubsystem::cancel_client_handles`].
struct HandleAliasEntry {
    /// Server-origin handle this alias indirects to. Lookups follow this
    /// into [`ServerSubsystem::handle_index`] to reach the authoritative
    /// entry. Single-hop only (install-time validation forbids alias→alias).
    target: ScheduledMutationHandle,
    /// Which client's prefix this alias was bound under. Tracked so
    /// disconnect cleanup can sweep stale aliases originated on behalf of
    /// the leaving client (the server-origin target itself lives on —
    /// upper-layer owns its lifecycle).
    bound_client: ClientHandle,
}

/// Failures when the upper layer injects a server-origin scheduled
/// mutation via [`ServerSubsystem::schedule_server_mutation`] or
/// [`ServerSubsystem::schedule_server_power_topology`].
///
/// A delay below the current [`ServerSubsystem::effective_floor`] is NOT
/// an error — it's silently clamped up, preserving the network-propagation
/// invariant without forcing the caller to know the floor. If the caller
/// genuinely needs a shorter delay, they lower the global floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    /// Requested `world_id` is unknown to the universe.
    WorldNotFound { world_id: WorldId },
    /// Requested `segment` is unknown to the universe.
    SegmentNotFound { segment: SegmentId },
    /// Requested `segment` belongs to a different world than `world_id`.
    CrossWorldSegment {
        segment: SegmentId,
        requested_world: WorldId,
        segment_world: WorldId,
    },
    /// `current_tick + effective_delay` overflows [`Ticks`]. The caller
    /// passed a delay large enough that the apply-at tick would wrap
    /// past `u32::MAX`. No silent wraparound — explicitly surfaced so
    /// upper-layer game rules can't accidentally schedule a mutation
    /// that lands at tick 0 a minute from now.
    DelayOverflow {
        current_tick: Ticks,
        requested_delay: Ticks,
    },
    /// A `handle_bindings` entry named a [`ClientId`] with no active
    /// session on this server. The upper layer passed a stale / made-up
    /// id. The call aborts with no side effects.
    BindingUnknownClient { client_id: ClientId },
    /// A `handle_bindings` entry's [`ScheduledMutationHandle`] does not
    /// carry the named client's assigned prefix in its top 32 bits. Also
    /// reject for `got_prefix == SERVER_ORIGIN_PREFIX` (no client is
    /// assigned the server prefix). The call aborts with no side effects.
    BindingPrefixMismatch {
        handle: ScheduledMutationHandle,
        expected_prefix: u32,
        got_prefix: u32,
    },
    /// A `handle_bindings` entry's handle is already live — either in the
    /// per-handle index (another scheduled / applied / failed entry), in
    /// the alias map (another active binding), or duplicated within the
    /// current `handle_bindings` vec. Installing would shadow the live
    /// entry. The call aborts with no side effects.
    BindingInUse { handle: ScheduledMutationHandle },
}

/// Failures when cancelling a scheduled mutation via
/// [`ServerSubsystem::cancel_scheduled`].
///
/// Storage cannot distinguish "already applied" from "never existed" —
/// both surface as [`Self::NotFound`]. If finer-grained tracking becomes
/// useful, add the variant alongside the code that produces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelError {
    /// No scheduled entry (segment-family or power-topology-family) carries
    /// this handle. Either the handle was never valid, it already applied,
    /// or a previous cancel removed it.
    NotFound { handle: ScheduledMutationHandle },
}

/// Reserved [`ClientHandle`] for `factory_host::ListenHost`'s in-process
/// local client. Listen-host registers exactly one client via this handle
/// on construction; every `LocalClientRequest` is routed through
/// `ServerView::process` under this identity so the loopback exercises
/// the same pipeline as a networked client.
///
/// Picked at the far end of the `u64` range so sequential test handles
/// (`ClientHandle(1)`, `ClientHandle(2)`, …) never collide with it by
/// accident.
pub const LISTEN_HOST_LOCAL_CLIENT: ClientHandle = ClientHandle(u64::MAX);

/// Re-export of the wire-contract liveness/drift threshold from
/// [`factory_protocol::LIVENESS_TIMEOUT_TICKS`]. Lives in factory-protocol
/// so both server (disconnect enforcement), client (`handle_mappings` GC
/// in `factory-client`), and the `AwaitingResync` snapshot-ack deadline
/// (via `acked_tick` reset on snapshot send) read the same value.
const LIVENESS_TIMEOUT_TICKS: Ticks = factory_protocol::LIVENESS_TIMEOUT_TICKS;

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
    /// Minimum latency floor applied to every scheduled mutation, in ticks.
    ///
    /// `None` = auto (today: effective floor of 1 tick; future: RTT-observed
    /// when that machinery lands). `Some(n)` = explicit override for tests /
    /// single-player / tuning. See [`Self::effective_floor`].
    ///
    /// Invariant: the effective floor is always `>= 1` so scheduled mutations
    /// are strictly future (the `apply_pending_mutations_impl` drain expects
    /// `apply_at_tick == current_tick + 1` or later — a floor of 0 would
    /// strand entries scheduled "at now" forever).
    min_apply_latency: Option<Ticks>,
    /// Monotonic sequence counter for server-origin
    /// [`ScheduledMutationHandle`] allocation. Combined with
    /// [`SERVER_ORIGIN_PREFIX`](factory_protocol::SERVER_ORIGIN_PREFIX) at
    /// allocation time so the top 32 bits stay zero — prevents silent
    /// collision with client handle prefixes after 2³² allocations.
    /// Used for `schedule_server_mutation` / `schedule_server_power_topology`
    /// *and* for `MutationRequest.handle = None` fallbacks. Panics on
    /// overflow.
    next_server_handle_seq: u32,
    /// Monotonic counter allocating per-client handle prefixes. Starts at
    /// 1; zero is reserved for server-origin handles
    /// ([`SERVER_ORIGIN_PREFIX`](factory_protocol::SERVER_ORIGIN_PREFIX)).
    /// Panics on overflow (4B clients per session is more than any realistic
    /// connection churn).
    next_client_prefix: u32,
    /// Diagnostic counter — number of wire `ClientCancelScheduledMutation`
    /// inputs the server silently dropped because the cancelling client did
    /// not originate the targeted handle (or the handle is server-origin
    /// and not cancellable from the wire). Bumped only on rejects, never
    /// on the not-found path. Exposed via
    /// [`Self::unauthorized_cancel_count`] for tests and ops visibility;
    /// migrates to a real metrics counter when that infrastructure lands.
    unauthorized_cancel_count: u64,
    /// Per-handle index. Keyed by [`ScheduledMutationHandle`], reflects
    /// the entry's lifecycle state (Scheduled / Applied / Failed).
    /// Populated at schedule time for every family (segment + power-
    /// topology, client- and server-origin); transitions on apply;
    /// removed on cancel. GC (see [`Self::gc_handle_index`] and
    /// [`Self::cancel_client_handles`]) prunes terminal entries via a
    /// per-tick tick-based retention window shared with the client's
    /// `handle_mappings` mirror, bounding memory for long-lived sessions.
    handle_index: HashMap<ScheduledMutationHandle, HandleIndexEntry>,
    /// Bound-handle aliases installed by `handle_bindings` on
    /// [`Self::schedule_server_mutation`] /
    /// [`Self::schedule_server_power_topology`]. Maps a client-supplied
    /// handle to the server-origin handle it piggybacks on, so a client's
    /// batch-2 `PendingInScheduled { handle }` ref resolves via the
    /// upper-layer-deferred batch's [`IdMappings`] at apply time. See
    /// [`HandleAliasEntry`] for lifecycle.
    handle_alias: HashMap<ScheduledMutationHandle, HandleAliasEntry>,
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
/// inside `apply_single_mutation`, which is exactly the point
/// `ListenHost` routes commits into client-side cache sync.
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
                min_apply_latency: None,
                next_server_handle_seq: 0,
                next_client_prefix: 1,
                unauthorized_cancel_count: 0,
                handle_index: HashMap::new(),
                handle_alias: HashMap::new(),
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

    /// Sets the minimum latency floor applied to every scheduled mutation,
    /// in ticks. `None` selects auto (today: effective floor of 1 tick);
    /// `Some(n)` forces an explicit override with `n >= 1`.
    ///
    /// The floor applies to both the segment [`MutationRequest`] family and
    /// the world-scoped power-topology family uniformly, and is also the
    /// lower bound that clamps server-origin
    /// [`ServerSubsystem::schedule_server_mutation`] delays. A
    /// per-request content-aware construction delay is not exposed at
    /// this layer — upper layers that need one intercept at their own
    /// protocol layer and inject the resulting mutation through the
    /// server-origin scheduling primitive with a caller-chosen delay.
    ///
    /// Passing `Some(0)` is a caller bug — a floor of 0 would schedule at
    /// `current_tick`, which the drain (at `current_tick + 1`) never
    /// revisits, so the mutation would strand forever. Debug builds
    /// `debug_assert!` on this; release builds coerce up to 1 via
    /// [`ServerSubsystem::effective_floor`].
    pub fn set_min_apply_latency(&mut self, floor: Option<Ticks>) {
        debug_assert!(
            floor != Some(0),
            "set_min_apply_latency(Some(0)) — a zero floor schedules at \
             current_tick which the drain skips, stranding the mutation; \
             pass Some(1) or higher"
        );
        self.server.min_apply_latency = floor;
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

    /// Returns the number of power-topology requests pending application.
    pub fn pending_power_topology_count(&self) -> usize {
        self.server.pending_power_topology_count()
    }

    /// Returns the diagnostic counter for wire `ClientCancelScheduledMutation`
    /// inputs the server silently dropped due to originator-ownership
    /// mismatch (or server-origin handles being wire-uncancellable). See
    /// [`ServerSubsystem::unauthorized_cancel_count`].
    pub fn unauthorized_cancel_count(&self) -> u64 {
        self.server.unauthorized_cancel_count()
    }

    /// Returns the sync state of a client.
    pub fn client_sync_state(&self, client: ClientHandle) -> Option<ClientSyncState> {
        self.server.client_sync_state(client)
    }

    /// Returns the last acked tick for a client.
    pub fn client_acked_tick(&self, client: ClientHandle) -> Option<Ticks> {
        self.server.client_acked_tick(client)
    }

    /// Injects a server-origin scheduled mutation. Forwards to
    /// [`ServerSubsystem::schedule_server_mutation`]; see there for the
    /// full contract (including `handle_bindings` semantics).
    pub fn schedule_server_mutation(
        &mut self,
        world_id: WorldId,
        segment: SegmentId,
        ops: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
        delay: Ticks,
        handle_bindings: Vec<(ClientId, ScheduledMutationHandle)>,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server.schedule_server_mutation(
            self.host.universe(),
            world_id,
            segment,
            ops,
            metadata,
            delay,
            handle_bindings,
        )
    }

    /// Injects a server-origin scheduled power-topology request. Forwards
    /// to [`ServerSubsystem::schedule_server_power_topology`].
    pub fn schedule_server_power_topology(
        &mut self,
        world_id: WorldId,
        ops: Vec<PowerTopologyOp>,
        metadata: Vec<Option<Vec<u8>>>,
        delay: Ticks,
        handle_bindings: Vec<(ClientId, ScheduledMutationHandle)>,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server.schedule_server_power_topology(
            self.host.universe(),
            world_id,
            ops,
            metadata,
            delay,
            handle_bindings,
        )
    }

    /// Cancels a scheduled mutation or power-topology request by handle.
    /// Forwards to [`ServerSubsystem::cancel_scheduled`] with
    /// `CancellationReason::ServerRequested`.
    pub fn cancel_scheduled(
        &mut self,
        handle: ScheduledMutationHandle,
    ) -> Result<Vec<ServerOutput>, CancelError> {
        self.server
            .cancel_scheduled(handle, CancellationReason::ServerRequested)
    }
}

impl ServerSubsystem {
    /// Constructs a bare `ServerSubsystem` sidecar (no `Universe` ownership).
    /// Used by `factory-host::ListenHost` which owns the shared `SimHost`
    /// externally.
    ///
    /// The minimum apply latency floor defaults to `None` (auto — effective
    /// floor of 1 tick). `execute_tick_impl` drains the pending-mutations
    /// queue at `current_tick + 1`, so a floor of 1 is the smallest value
    /// that causes the mutation to apply during the very next `tick()`
    /// call (a floor of 0 would land at `current_tick` which the drain
    /// never revisits, stranding the mutation forever). This preserves the
    /// synchronous-mutation feel of the old `ClientSubsystem::new_offline`
    /// path. Override via [`Self::set_min_apply_latency`].
    pub fn new_bare() -> Self {
        Self {
            clients: HashMap::new(),
            pending_mutations: BTreeMap::new(),
            pending_power_topology: BTreeMap::new(),
            min_apply_latency: None,
            next_server_handle_seq: 0,
            next_client_prefix: 1,
            unauthorized_cancel_count: 0,
            handle_index: HashMap::new(),
            handle_alias: HashMap::new(),
        }
    }

    /// Allocates a fresh server-origin [`ScheduledMutationHandle`]
    /// inside [`SERVER_ORIGIN_PREFIX`]. Used for
    /// `schedule_server_mutation` / `schedule_server_power_topology` and
    /// for the `MutationRequest.handle = None` fallback path. Monotonic;
    /// wraparound of the 32-bit sequence panics (4B server-origin handles
    /// per session is well above any realistic workload).
    fn allocate_handle(&mut self) -> ScheduledMutationHandle {
        let handle =
            ScheduledMutationHandle::new(SERVER_ORIGIN_PREFIX, self.next_server_handle_seq);
        self.next_server_handle_seq = self
            .next_server_handle_seq
            .checked_add(1)
            .expect("server-origin handle seq u32 counter overflow");
        handle
    }

    /// Allocates a fresh per-client handle prefix. Never returns 0
    /// (reserved for server-origin). Panics on overflow after 4B clients.
    fn allocate_client_prefix(&mut self) -> u32 {
        let prefix = self.next_client_prefix;
        self.next_client_prefix = self
            .next_client_prefix
            .checked_add(1)
            .expect("client handle-prefix u32 counter overflow");
        prefix
    }

    /// Returns the handle prefix assigned to `client`, or `None` if the
    /// client isn't registered.
    pub fn client_handle_prefix(&self, client: ClientHandle) -> Option<u32> {
        self.clients.get(&client).map(|s| s.handle_prefix)
    }

    /// Sets the minimum latency floor. See
    /// [`DedicatedServer::set_min_apply_latency`] for the full contract
    /// (including the `Some(0)` debug-assert).
    pub fn set_min_apply_latency(&mut self, floor: Option<Ticks>) {
        debug_assert!(
            floor != Some(0),
            "set_min_apply_latency(Some(0)) — see DedicatedServer::set_min_apply_latency"
        );
        self.min_apply_latency = floor;
    }

    /// Returns the effective latency floor in ticks. Always `>= 1`.
    pub fn effective_floor(&self) -> Ticks {
        self.min_apply_latency.unwrap_or(1).max(1)
    }

    /// Validates a `handle_bindings` vec ahead of a server-origin schedule.
    /// Each `(client_id, bound_handle)` must (a) name an active client,
    /// (b) carry that client's assigned prefix in `bound_handle`, and
    /// (c) not collide with any entry already in the index, the alias map,
    /// or an earlier binding in the same vec. The whole vec is rejected on
    /// first failure — server-origin scheduling is transactional, no
    /// partial aliasing.
    fn validate_handle_bindings(
        &self,
        bindings: &[(ClientId, ScheduledMutationHandle)],
    ) -> Result<(), ScheduleError> {
        let mut seen: HashSet<ScheduledMutationHandle> = HashSet::new();
        for &(client_id, bound_handle) in bindings {
            let client_handle = ClientHandle(client_id.0);
            let Some(expected_prefix) = self.client_handle_prefix(client_handle) else {
                return Err(ScheduleError::BindingUnknownClient { client_id });
            };
            let got_prefix = bound_handle.prefix();
            if got_prefix != expected_prefix {
                return Err(ScheduleError::BindingPrefixMismatch {
                    handle: bound_handle,
                    expected_prefix,
                    got_prefix,
                });
            }
            if self.handle_index.contains_key(&bound_handle)
                || self.handle_alias.contains_key(&bound_handle)
                || !seen.insert(bound_handle)
            {
                return Err(ScheduleError::BindingInUse {
                    handle: bound_handle,
                });
            }
        }
        Ok(())
    }

    /// Installs validated bindings as single-hop aliases pointing at
    /// `target`. Caller must have run [`Self::validate_handle_bindings`]
    /// first and confirmed the server-origin schedule succeeded.
    fn install_handle_bindings(
        &mut self,
        bindings: Vec<(ClientId, ScheduledMutationHandle)>,
        target: ScheduledMutationHandle,
    ) {
        for (client_id, bound_handle) in bindings {
            self.handle_alias.insert(
                bound_handle,
                HandleAliasEntry {
                    target,
                    bound_client: ClientHandle(client_id.0),
                },
            );
        }
    }

    /// Injects a server-origin scheduled mutation targeting `segment` in
    /// `world_id`, to apply at `current_tick + max(delay, effective_floor())`.
    ///
    /// Used by upper-layer game rules (construction drones, NPC-placed
    /// entities, timed events) that own state factory-lib doesn't know
    /// about. The upper layer decides when the mutation should apply and
    /// invokes this primitive with the resulting delay; factory-lib handles
    /// scheduling, broadcast, and deterministic apply.
    ///
    /// Delay-clamping contract: if `delay < effective_floor()`, the
    /// effective delay is silently raised to the floor and a debug log
    /// line records the clamp. No error is returned — the floor is a
    /// network-propagation invariant that applies to every scheduled
    /// mutation (even server-origin, which still broadcasts to all
    /// clients who need time to receive `MutationScheduled` before apply).
    ///
    /// On success, returns the newly allocated [`ScheduledMutationHandle`]
    /// and the [`ServerOutput`] stream to dispatch (a single
    /// `BroadcastMutationScheduled` with `origin: Server`). No
    /// `MutationAccepted` unicast is emitted — there's no originating
    /// client to ack.
    ///
    /// `handle_bindings` preserves client-originated handle continuity
    /// when the upper layer intercepts a client's batch 1 and redirects
    /// it through server-origin scheduling (e.g. construction-drone
    /// defer). Each `(client_id, bound_handle)` installs a single-hop
    /// alias in the handle index so the same client's batch 2 with
    /// `PendingInScheduled { handle: bound_handle, op_index }` resolves
    /// via this call's target at apply time. Pass `vec![]` when the
    /// server-origin mutation has no client-side continuity to preserve
    /// (NPC actions, world events, timed research, etc.). Aliases are
    /// swept on target GC, target cancel, or bound-client disconnect;
    /// bound handles behave as server-origin for wire-cancel ownership
    /// (upper layer owns cancel, not the bound client).
    ///
    /// Same-tick ordering: if `delay` and the bound client's batch-2
    /// delay resolve to the same `apply_at_tick`, resolution depends on
    /// enqueue order within that tick's drain — and that ordering is
    /// not a contract. Orchestrators must schedule the bound client's
    /// follow-up batch at a strictly later `apply_at_tick` than this
    /// call's target, or accept that same-tick forward refs are
    /// orchestration bugs that may surface as `UnresolvedHandle`.
    // too_many_arguments allow: every param is a distinct axis of the
    // schedule primitive (target world/segment, ops+metadata payload,
    // timing, binding continuity); bundling would obscure the call shape.
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_server_mutation(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        segment: SegmentId,
        ops: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
        delay: Ticks,
        handle_bindings: Vec<(ClientId, ScheduledMutationHandle)>,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        if universe.world(world_id).is_none() {
            return Err(ScheduleError::WorldNotFound { world_id });
        }
        match universe.world_for_segment(segment) {
            None => return Err(ScheduleError::SegmentNotFound { segment }),
            Some(w) if w != world_id => {
                return Err(ScheduleError::CrossWorldSegment {
                    segment,
                    requested_world: world_id,
                    segment_world: w,
                });
            }
            Some(_) => {}
        }
        self.validate_handle_bindings(&handle_bindings)?;

        let current = universe.current_tick();
        let floor = self.effective_floor();
        let effective_delay = delay.max(floor);
        if delay < floor {
            debug!(
                "schedule_server_mutation: delay {} below floor {}, clamping up",
                delay, floor
            );
        }
        let apply_at_tick =
            current
                .checked_add(effective_delay)
                .ok_or(ScheduleError::DelayOverflow {
                    current_tick: current,
                    requested_delay: effective_delay,
                })?;
        let handle = self.allocate_handle();
        let origin = ScheduledMutationOrigin::Server;

        let wire = MutationScheduled {
            request_id: 0,
            handle,
            origin,
            segment_id: segment,
            operations: ops,
            operation_metadata: metadata,
            accepted_at_tick: current,
            apply_at_tick,
        };
        let broadcast = wire.clone();

        self.pending_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledMutation {
                wire,
                originator: None,
            });
        self.index_scheduled(handle, HandleFamily::Segment, apply_at_tick, None);
        self.install_handle_bindings(handle_bindings, handle);

        debug!(
            "Server-origin mutation handle={:?} scheduled for tick {} (delay={})",
            handle, apply_at_tick, effective_delay
        );

        Ok((
            handle,
            vec![ServerOutput::BroadcastMutationScheduled(broadcast)],
        ))
    }

    /// Power-topology sibling of [`Self::schedule_server_mutation`].
    /// Semantics are identical: upper layer chooses the delay, factory-lib
    /// enforces the floor, schedules, and broadcasts.
    ///
    /// `handle_bindings` carries the same continuity contract as the
    /// segment variant. Exists on this family for API symmetry and to
    /// reserve the slot for future cross-family ref resolution — today
    /// the cross-batch resolver only rewrites segment refs, so a power-
    /// topology binding primarily affects wire-cancel ownership (bound
    /// handle treated as server-origin for wire cancels) and the server
    /// accounts for the alias in GC/disconnect paths.
    pub fn schedule_server_power_topology(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        ops: Vec<PowerTopologyOp>,
        metadata: Vec<Option<Vec<u8>>>,
        delay: Ticks,
        handle_bindings: Vec<(ClientId, ScheduledMutationHandle)>,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        if universe.world(world_id).is_none() {
            return Err(ScheduleError::WorldNotFound { world_id });
        }
        self.validate_handle_bindings(&handle_bindings)?;

        let current = universe.current_tick();
        let floor = self.effective_floor();
        let effective_delay = delay.max(floor);
        if delay < floor {
            debug!(
                "schedule_server_power_topology: delay {} below floor {}, clamping up",
                delay, floor
            );
        }
        let apply_at_tick =
            current
                .checked_add(effective_delay)
                .ok_or(ScheduleError::DelayOverflow {
                    current_tick: current,
                    requested_delay: effective_delay,
                })?;
        let handle = self.allocate_handle();
        let origin = ScheduledMutationOrigin::Server;

        let wire = PowerTopologyScheduled {
            request_id: 0,
            handle,
            origin,
            world_id,
            ops,
            op_metadata: metadata,
            accepted_at_tick: current,
            apply_at_tick,
        };
        let broadcast = wire.clone();

        self.pending_power_topology
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledPowerTopology {
                wire,
                originator: None,
            });
        self.index_scheduled(handle, HandleFamily::PowerTopology, apply_at_tick, None);
        self.install_handle_bindings(handle_bindings, handle);

        debug!(
            "Server-origin power-topology handle={:?} scheduled for tick {} (world {:?}, delay={})",
            handle, apply_at_tick, world_id, effective_delay
        );

        Ok((
            handle,
            vec![ServerOutput::BroadcastPowerTopologyScheduled(broadcast)],
        ))
    }

    /// Returns the count of wire `ClientCancelScheduledMutation` inputs
    /// the server has silently dropped because the cancelling client did
    /// not originate the handle (or the handle is server-origin and not
    /// cancellable from the wire). Diagnostic — exposed for tests and ops
    /// visibility ahead of real metrics infrastructure.
    pub fn unauthorized_cancel_count(&self) -> u64 {
        self.unauthorized_cancel_count
    }

    /// Looks up which client (if any) owns the scheduled entry with the
    /// given handle, without mutating the queues. Returns
    /// [`HandleLookup::ClientOrigin`] for client-origin entries,
    /// [`HandleLookup::ServerOrigin`] for entries scheduled via
    /// [`Self::schedule_server_mutation`] / [`Self::schedule_server_power_topology`],
    /// and [`HandleLookup::NotFound`] when the handle is in neither queue.
    ///
    /// Used by the wire-cancel path
    /// ([`handle_client_cancel_scheduled_impl`]) to gate on originator
    /// ownership before forwarding to [`Self::cancel_scheduled`]. O(1)
    /// lookup via [`Self::handle_index`]; only entries in the
    /// `Scheduled` state are reported — terminal `Applied`/`Failed` map
    /// to `NotFound` (cancel is best-effort, you can't cancel what
    /// already committed).
    fn find_handle_originator(&self, handle: ScheduledMutationHandle) -> HandleLookup {
        let Some(entry) = self.handle_index.get(&handle) else {
            // Alias hit: the handle is a client-supplied binding the
            // upper layer redirected through server-origin scheduling.
            // Ownership lives with the upper layer, not the bound
            // client — report as server-origin so the wire-cancel gate
            // silently drops the request (same branch that handles
            // non-aliased server-origin handles).
            if self.handle_alias.contains_key(&handle) {
                return HandleLookup::ServerOrigin;
            }
            return HandleLookup::NotFound;
        };
        match entry {
            HandleIndexEntry::Scheduled { originator, .. } => match originator {
                Some(c) => HandleLookup::ClientOrigin(*c),
                None => HandleLookup::ServerOrigin,
            },
            HandleIndexEntry::Applied { .. } | HandleIndexEntry::Failed { .. } => {
                HandleLookup::NotFound
            }
        }
    }

    /// Registers a freshly-scheduled entry in the per-handle index. All
    /// four schedule paths (client-origin + server-origin × segment +
    /// power-topology) call this after pushing to the pending-tick vec.
    ///
    /// By the time this runs, the caller has already ensured the handle
    /// is collision-free: client-supplied handles pass through the
    /// `HandleInUse` reject path in `handle_client_{mutation,power_topology}_impl`,
    /// and server-origin handles come from `allocate_handle()` which
    /// monotonically increments inside `SERVER_ORIGIN_PREFIX`. A
    /// collision here means one of those invariants broke — panic
    /// loudly rather than silently overwriting a live entry.
    fn index_scheduled(
        &mut self,
        handle: ScheduledMutationHandle,
        family: HandleFamily,
        apply_at_tick: Ticks,
        originator: Option<ClientHandle>,
    ) {
        assert!(
            !self.handle_index.contains_key(&handle),
            "handle {handle:?} already present in index — ingress collision guard bypassed"
        );
        self.handle_index.insert(
            handle,
            HandleIndexEntry::Scheduled {
                family,
                apply_at_tick,
                originator,
            },
        );
    }

    /// Transitions an entry from `Scheduled` to `Applied` with the
    /// provided mappings. Called from the apply phase for both families.
    /// No-op if the entry isn't in `Scheduled` state (shouldn't happen,
    /// but `debug_assert` rather than panic in release).
    fn index_transition_applied(
        &mut self,
        handle: ScheduledMutationHandle,
        mappings: AppliedMappings,
        applied_at_tick: Ticks,
    ) {
        let Some(entry) = self.handle_index.get_mut(&handle) else {
            debug_assert!(false, "apply-time transition for unknown handle {handle:?}");
            return;
        };
        let originator = entry.originator();
        *entry = HandleIndexEntry::Applied {
            mappings,
            applied_at_tick,
            originator,
        };
    }

    /// Transitions an entry from `Scheduled` to `Failed`. Called when
    /// the apply phase surfaces an error that prevents any id mappings
    /// from being recorded.
    fn index_transition_failed(&mut self, handle: ScheduledMutationHandle, applied_at_tick: Ticks) {
        let Some(entry) = self.handle_index.get_mut(&handle) else {
            debug_assert!(false, "apply-time failure for unknown handle {handle:?}");
            return;
        };
        let originator = entry.originator();
        *entry = HandleIndexEntry::Failed {
            applied_at_tick,
            originator,
        };
    }

    /// Prunes terminal (`Applied` / `Failed`) entries older than the
    /// shared [`factory_protocol::handle_retention_cutoff`] bound.
    ///
    /// Single tick-based GC covers both client-origin and server-origin
    /// entries under one policy: anything applied more than
    /// [`LIVENESS_TIMEOUT_TICKS`] ticks in the past is unreachable from
    /// any still-connected participant (a client behind by more than
    /// that window has already been disconnected by the liveness check).
    /// Matches the client-side `handle_mappings` GC exactly — both
    /// participants retain the same window, which is what lets the
    /// cross-batch resolver stay consistent across them.
    ///
    /// Replaces a prior per-ack (`gc_handle_index_for_ack`) +
    /// per-originator-server (`gc_server_origin_handles`) split. The
    /// old split was tighter in the steady state but diverged from the
    /// client policy under cross-client refs.
    ///
    /// TODO(cross-client refs): when cross-client refs become a
    /// supported workflow, confirm this window is large enough to cover
    /// the worst-case chain: client A submits a handle, client B
    /// receives the broadcast, client B submits a batch referencing
    /// A's handle. With `LIVENESS_TIMEOUT_TICKS` the upper bound on
    /// this chain is network RTT + min_apply_latency, all of which are
    /// << `LIVENESS_TIMEOUT_TICKS` in any realistic deployment.
    fn gc_handle_index(&mut self, current_tick: Ticks) {
        let cutoff = factory_protocol::handle_retention_cutoff(current_tick);
        if cutoff == 0 {
            return;
        }
        self.handle_index
            .retain(|_, entry| match entry.terminal_tick() {
                Some(t) => t >= cutoff,
                None => true, // keep Scheduled entries until apply/cancel
            });
        // Aliases are only useful while their target is live. After
        // the index retain above drops terminal targets past the
        // retention window, sweep aliases that now point at nothing.
        // Disjoint field borrows: immutable read of `handle_index`,
        // mutable retain on `handle_alias` (separate fields).
        let live_targets = &self.handle_index;
        self.handle_alias
            .retain(|_, alias| live_targets.contains_key(&alias.target));
    }

    /// Disconnect cleanup: cancels every *scheduled* entry the client
    /// originated (emits `BroadcastMutationCancelled` per handle so
    /// other clients tear down pre-apply animations), then drops any
    /// remaining terminal (`Applied`/`Failed`) entries from the index.
    ///
    /// Previously the disconnect path called a plain `retain` on the
    /// index but left the client's entries in `pending_mutations` /
    /// `pending_power_topology` untouched — when those eventually
    /// drained at apply time, the transition hit an "unknown handle"
    /// early-return path that in release silently skipped lifecycle
    /// bookkeeping. Worse, apply-time failures for those entries routed
    /// `RejectMutation` at a stale client handle instead of broadcasting
    /// a terminal cancel.
    fn cancel_client_handles(&mut self, client: ClientHandle) -> Vec<ServerOutput> {
        // Collect scheduled handles first so we aren't mutating
        // handle_index during the iteration that sources them.
        let scheduled_handles: Vec<ScheduledMutationHandle> = self
            .handle_index
            .iter()
            .filter_map(|(h, entry)| match entry {
                HandleIndexEntry::Scheduled { originator, .. } if *originator == Some(client) => {
                    Some(*h)
                }
                _ => None,
            })
            .collect();
        let mut outputs = Vec::with_capacity(scheduled_handles.len());
        for handle in scheduled_handles {
            // Disconnect is the authoritative cancel reason: this is a
            // server-driven teardown for a client that went away.
            match self.cancel_scheduled(handle, CancellationReason::ServerRequested) {
                Ok(mut o) => outputs.append(&mut o),
                Err(_) => {
                    // Handle transitioned between the iteration snapshot
                    // and the cancel call (e.g. it just applied). No-op.
                }
            }
        }
        // Drop any remaining terminal entries the client no longer
        // cares about. `cancel_scheduled` already removed the
        // Scheduled ones.
        self.handle_index
            .retain(|_, entry| entry.originator() != Some(client));
        // Retire aliases bound on behalf of the leaving client. The
        // server-origin target lives on — upper-layer owns its
        // lifecycle and may cancel separately — but the alias no longer
        // has a client-side referent to serve.
        self.handle_alias
            .retain(|_, alias| alias.bound_client != client);
        outputs
    }

    /// Returns the index entry for `handle`, if any. Used by B3's
    /// cross-batch resolver (and, pre-B3, by tests that assert
    /// lifecycle-state transitions).
    #[allow(dead_code)] // consumed by B3's apply-time resolver
    fn handle_index_entry(&self, handle: ScheduledMutationHandle) -> Option<&HandleIndexEntry> {
        self.handle_index.get(&handle)
    }

    /// Cancels a scheduled mutation (either segment-family or power-
    /// topology-family) by handle, before its `apply_at_tick` fires.
    /// Returns a broadcast [`MutationCancelled`] message for every
    /// connected client so non-originators can tear down pre-apply
    /// animations. If no queued entry carries the handle, returns
    /// [`CancelError::NotFound`] and emits no broadcast.
    ///
    /// Use case: upper-layer game rules invoke this for server-origin
    /// entries (construction-drone pick-up, cancelled NPC action, timed
    /// event preempted). Client-submitted cancels land through
    /// [`ServerInput::ClientCancelScheduledMutation`], which forwards to
    /// this method *after* the wire-path handler has gated on originator
    /// ownership — this method itself is reason-agnostic and does not
    /// re-check ownership, so in-process callers can cancel any handle.
    ///
    /// Search is linear across both scheduled BTreeMaps; queues are small
    /// (bounded by the effective floor window × typical submission rate).
    pub fn cancel_scheduled(
        &mut self,
        handle: ScheduledMutationHandle,
        reason: CancellationReason,
    ) -> Result<Vec<ServerOutput>, CancelError> {
        // Fast path: consult the per-handle index to locate the entry in
        // O(1). Only `Scheduled` entries are cancellable (Applied/Failed
        // already committed and can't be undone).
        let Some(entry) = self.handle_index.get(&handle) else {
            return Err(CancelError::NotFound { handle });
        };
        let (family, tick) = match entry {
            HandleIndexEntry::Scheduled {
                family,
                apply_at_tick,
                ..
            } => (*family, *apply_at_tick),
            HandleIndexEntry::Applied { .. } | HandleIndexEntry::Failed { .. } => {
                return Err(CancelError::NotFound { handle });
            }
        };
        match family {
            HandleFamily::Segment => {
                let queue = self
                    .pending_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                queue.retain(|m| m.wire.handle != handle);
                if queue.is_empty() {
                    self.pending_mutations.remove(&tick);
                }
            }
            HandleFamily::PowerTopology => {
                let queue = self
                    .pending_power_topology
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                queue.retain(|r| r.wire.handle != handle);
                if queue.is_empty() {
                    self.pending_power_topology.remove(&tick);
                }
            }
        }
        self.handle_index.remove(&handle);
        // Sweep any aliases that pointed at the cancelled target.
        // Bound handles become stale once the target's `IdMappings`
        // are gone; leaving them would let a later `PendingInScheduled`
        // ref silently hit a dead alias. Redundant with
        // `gc_handle_index`'s alias retain but makes the invariant
        // observable at the cancel site.
        self.handle_alias.retain(|_, alias| alias.target != handle);
        debug!(
            "Cancelled scheduled entry handle={:?} family={:?} tick={} (reason={:?})",
            handle, family, tick, reason
        );
        Ok(vec![ServerOutput::BroadcastMutationCancelled(
            MutationCancelled { handle, reason },
        )])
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

    /// Returns the number of power-topology requests pending application.
    pub fn pending_power_topology_count(&self) -> usize {
        self.pending_power_topology.values().map(|v| v.len()).sum()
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
        let handle_prefix = self.allocate_client_prefix();
        self.clients.insert(
            LISTEN_HOST_LOCAL_CLIENT,
            ClientState {
                assigned_worlds: Vec::new(),
                assigned_segments: Vec::new(),
                acked_tick: current_tick,
                sync_state: ClientSyncState::Healthy,
                handle_prefix,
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
        let advanced = if let Some(state) = self.clients.get_mut(&client)
            && tick > state.acked_tick
        {
            state.acked_tick = tick;
            true
        } else {
            false
        };
        // Handle-index GC is tick-based and runs per-tick from
        // `execute_tick_impl` via `gc_handle_index`; no per-ack call
        // needed here.
        let _ = advanced;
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
        let advanced = if tick > state.acked_tick {
            state.acked_tick = tick;
            debug!("Client {:?} acked tick {}", client, tick);
            true
        } else {
            false
        };
        // A retransmitted or stale ack (tick <= acked_tick) is silently
        // absorbed — it's not a protocol error, just a duplicate. Still
        // clears `AwaitingResync` because any ack post-snapshot means the
        // client has applied the snapshot and is back in sync.
        if state.sync_state == ClientSyncState::AwaitingResync {
            info!("Client {:?} resynced at tick {}", client, tick);
            state.sync_state = ClientSyncState::Healthy;
        }
        // Handle-index GC is tick-based and runs per-tick from
        // `execute_tick_impl`; no per-ack call needed.
        let _ = advanced;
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
                let outputs = self.server.cancel_client_handles(client);
                info!("Client {:?} disconnected", client);
                outputs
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
            ServerInput::ClientCancelScheduledMutation { client, cancel } => {
                handle_client_cancel_scheduled_impl(self.server, client, cancel)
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

/// Shape returned by [`build_snapshot_and_pending_mutations`]. Grouped as
/// a struct rather than a tuple so adding wire-companion fields
/// (`handle_id_mappings`) doesn't require every call site to unpack +
/// re-pack arms.
struct SnapshotBundle {
    snapshot: factory_core::world::UniverseSnapshot,
    pending_mutations: Vec<MutationScheduled>,
    pending_power_topology: Vec<PowerTopologyScheduled>,
    handle_id_mappings: Vec<(ScheduledMutationHandle, IdMappings)>,
}

/// Builds a `UniverseSnapshot` + the subset of pending mutations that
/// belong to `segments`, plus the handle-index entries those pending
/// mutations reference via cross-batch refs. Shared between
/// initial-assign (`handle_assign_client_impl`) and client-initiated
/// resync (`handle_client_request_resync_impl`).
fn build_snapshot_and_pending_mutations(
    universe: &Universe,
    server: &ServerSubsystem,
    segments: &[SegmentId],
    worlds: &[WorldId],
) -> SnapshotBundle {
    let snapshot = universe.snapshot();
    let segment_set: std::collections::HashSet<SegmentId> = segments.iter().copied().collect();
    let world_set: std::collections::HashSet<WorldId> = worlds.iter().copied().collect();
    let pending_mutations: Vec<MutationScheduled> = server
        .pending_mutations
        .iter()
        .flat_map(|(_, mutations)| mutations.iter())
        .filter(|m| segment_set.contains(&m.wire.segment_id))
        .map(|m| m.wire.clone())
        .collect();
    let pending_power_topology: Vec<PowerTopologyScheduled> = server
        .pending_power_topology
        .iter()
        .flat_map(|(_, reqs)| reqs.iter())
        .filter(|r| world_set.contains(&r.wire.world_id))
        .map(|r| r.wire.clone())
        .collect();

    // Collect the set of handles referenced via cross-batch refs by the
    // pending mutations we're shipping. Ship their `Applied` mappings
    // with the snapshot so a late-join / resync client can resolve
    // those refs without the server having to pre-rewrite ops on the
    // wire.
    //
    // Alias-backed handles (upper-layer-intercept bindings) do not have
    // their own index entry — they alias a server-origin target's
    // `IdMappings`. Materialize the indirection at export time: the
    // client rehydrates its plain `handle_mappings` map from this vec,
    // and by emitting `(bound_handle, target_mappings)` we keep the
    // client's bare-map resolver working without teaching it about
    // aliases.
    let mut referenced_handles: Vec<ScheduledMutationHandle> = Vec::new();
    for m in &pending_mutations {
        collect_referenced_handles(&m.operations, &mut referenced_handles);
    }
    referenced_handles.sort();
    referenced_handles.dedup();
    let handle_id_mappings: Vec<(ScheduledMutationHandle, IdMappings)> = referenced_handles
        .into_iter()
        .filter_map(|h| {
            // Direct hit: handle lives in the index (typical case —
            // client-origin or server-origin without binding).
            if let Some(HandleIndexEntry::Applied {
                mappings: AppliedMappings::Segment(m),
                ..
            }) = server.handle_index.get(&h)
            {
                return Some((h, m.clone()));
            }
            // Alias hit: follow once to the target's entry.
            if let Some(alias) = server.handle_alias.get(&h)
                && let Some(HandleIndexEntry::Applied {
                    mappings: AppliedMappings::Segment(m),
                    ..
                }) = server.handle_index.get(&alias.target)
            {
                return Some((h, m.clone()));
            }
            None
        })
        .collect();

    SnapshotBundle {
        snapshot,
        pending_mutations,
        pending_power_topology,
        handle_id_mappings,
    }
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

    let handle_prefix = server.allocate_client_prefix();
    server.clients.insert(
        client,
        ClientState {
            assigned_worlds: worlds.clone(),
            assigned_segments: segments.clone(),
            acked_tick: current,
            sync_state: ClientSyncState::Healthy,
            handle_prefix,
        },
    );

    let bundle = build_snapshot_and_pending_mutations(universe, server, &segments, &worlds);

    vec![
        ServerOutput::SendWelcome {
            client,
            assigned_segments: segments,
            initial_tick: current,
            handle_prefix,
        },
        ServerOutput::SendUniverseSnapshot {
            client,
            snapshot: Box::new(bundle.snapshot),
            pending_mutations: bundle.pending_mutations,
            pending_power_topology: bundle.pending_power_topology,
            handle_id_mappings: bundle.handle_id_mappings,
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
    let bundle = build_snapshot_and_pending_mutations(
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

    // Transition to AwaitingResync after the snapshot is built. Reset
    // `acked_tick` to `current` so the unified drift check
    // (`check_client_drift_impl`) gives the client a fresh
    // `LIVENESS_TIMEOUT_TICKS` window to process the snapshot and ack
    // a post-snapshot tick. Eliminates the parallel RESYNC_TIMEOUT
    // constant + `resync_sent_at` tracking (prior code) in favor of
    // one drift formula — the "client is silent for too long"
    // semantic is the same in both states; only the time-of-reset
    // differs.
    let state = server
        .clients
        .get_mut(&client)
        .expect("existence rechecked");
    state.sync_state = ClientSyncState::AwaitingResync;
    state.acked_tick = current;

    vec![ServerOutput::SendUniverseSnapshot {
        client,
        snapshot: Box::new(bundle.snapshot),
        pending_mutations: bundle.pending_mutations,
        pending_power_topology: bundle.pending_power_topology,
        handle_id_mappings: bundle.handle_id_mappings,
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

    let expected_prefix = client_state.handle_prefix;

    // Schedule-time validation: reject only hard failures (unknown
    // segment). Wire-ref generation claims and projected-state
    // contradictions are deferred to apply time, where they surface as
    // per-op failures in `AppliedMutation::operation_failures`.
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

    // Schedule the mutation
    let current = universe.current_tick();
    let delay = server.effective_floor();
    let apply_at_tick = current + delay;

    // Resolve the handle: honor a client-supplied handle if its prefix
    // matches this client's assigned prefix; otherwise reject
    // (HandleUnauthorized). `None` falls back to server-allocated (prefix-0)
    // so pre-welcome / offline / test call paths keep working.
    let handle = match request.handle {
        Some(h) => {
            if h.prefix() != expected_prefix {
                warn!(
                    "Client {:?} submitted handle {:?} with prefix {} (expected {})",
                    client,
                    h,
                    h.prefix(),
                    expected_prefix
                );
                return vec![ServerOutput::RejectMutation {
                    client,
                    rejection: MutationRejected {
                        request_id: request.request_id,
                        error: MutationErrorKind::HandleUnauthorized {
                            handle: h,
                            expected_prefix,
                        },
                    },
                }];
            }
            // Collision check: client-supplied handles can collide with
            // their own in-flight handles (reused seq), terminal index
            // entries the ack-GC hasn't pruned yet, or an active alias
            // installed by an upper-layer `schedule_server_mutation`
            // binding. Reject explicitly rather than silently
            // shadowing the existing entry.
            if server.handle_index.contains_key(&h) || server.handle_alias.contains_key(&h) {
                warn!(
                    "Client {:?} submitted handle {:?} but it's already in the server index or alias map",
                    client, h
                );
                return vec![ServerOutput::RejectMutation {
                    client,
                    rejection: MutationRejected {
                        request_id: request.request_id,
                        error: MutationErrorKind::HandleInUse { handle: h },
                    },
                }];
            }
            h
        }
        None => server.allocate_handle(),
    };
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));

    let wire = MutationScheduled {
        request_id: request.request_id,
        handle,
        origin,
        segment_id: request.segment_id,
        operations: request.operations,
        operation_metadata: request.operation_metadata,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();

    server
        .pending_mutations
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledMutation {
            wire,
            originator: Some(client),
        });
    server.index_scheduled(handle, HandleFamily::Segment, apply_at_tick, Some(client));

    debug!(
        "Mutation request_id={} handle={:?} from {:?} scheduled for tick {} (delay={})",
        broadcast.request_id, handle, client, apply_at_tick, delay
    );

    vec![ServerOutput::BroadcastMutationScheduled(broadcast)]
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

    if universe.world(request.world_id).is_none() {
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

    let expected_prefix = server
        .clients
        .get(&client)
        .expect("client existence re-checked above")
        .handle_prefix;

    let current = universe.current_tick();
    let apply_at_tick = current + server.effective_floor();

    // Resolve handle (same contract as `handle_client_mutation_impl`).
    let handle = match request.handle {
        Some(h) => {
            if h.prefix() != expected_prefix {
                warn!(
                    "Client {:?} submitted power-topology handle {:?} with prefix {} (expected {})",
                    client,
                    h,
                    h.prefix(),
                    expected_prefix
                );
                return vec![ServerOutput::RejectPowerTopology {
                    client,
                    rejection: PowerTopologyRejected {
                        request_id: request.request_id,
                        error: PowerTopologyErrorKind::HandleUnauthorized {
                            claimed_prefix: h.prefix(),
                            expected_prefix,
                        },
                    },
                }];
            }
            if server.handle_index.contains_key(&h) || server.handle_alias.contains_key(&h) {
                warn!(
                    "Client {:?} submitted power-topology handle {:?} but it's already in the server index or alias map",
                    client, h
                );
                return vec![ServerOutput::RejectPowerTopology {
                    client,
                    rejection: PowerTopologyRejected {
                        request_id: request.request_id,
                        error: PowerTopologyErrorKind::HandleInUse,
                    },
                }];
            }
            h
        }
        None => server.allocate_handle(),
    };
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));

    let wire = PowerTopologyScheduled {
        request_id: request.request_id,
        handle,
        origin,
        world_id: request.world_id,
        ops: request.ops,
        op_metadata: request.op_metadata,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();

    server
        .pending_power_topology
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledPowerTopology {
            wire,
            originator: Some(client),
        });
    server.index_scheduled(
        handle,
        HandleFamily::PowerTopology,
        apply_at_tick,
        Some(client),
    );

    debug!(
        "Power-topology request_id={} handle={:?} from {:?} scheduled for tick {} (world {:?})",
        broadcast.request_id, handle, client, apply_at_tick, broadcast.world_id,
    );

    vec![ServerOutput::BroadcastPowerTopologyScheduled(broadcast)]
}

/// Free-function helper: validate and process a client cancel request.
///
/// Gates the wire `CancelScheduledMutation` ingress on originator
/// ownership ahead of forwarding to [`ServerSubsystem::cancel_scheduled`]:
///
/// - **Originator owns the handle** → forward to `cancel_scheduled`,
///   broadcast `MutationCancelled { reason: ClientRequested }` to peers.
/// - **Originator does NOT own the handle** → silently drop (no wire error
///   so we don't leak ownership info to potential griefers). Logs at
///   `warn!` and bumps
///   [`ServerSubsystem::unauthorized_cancel_count`] for diagnostics.
/// - **Handle is server-origin** → silently drop. Server-origin entries
///   are only cancellable via the in-process
///   [`ServerSubsystem::cancel_scheduled`] path (no wire surface).
/// - **Handle not found** → silently drop. Either never-existed or
///   already drained past `apply_at_tick`; storage cannot distinguish.
///   Logged at `debug!` (cancel is best-effort, not-found is normal).
fn handle_client_cancel_scheduled_impl(
    server: &mut ServerSubsystem,
    client: ClientHandle,
    cancel: CancelScheduledMutation,
) -> Vec<ServerOutput> {
    if !server.clients.contains_key(&client) {
        warn!(
            "Cancel from unknown client {:?}, handle={:?}",
            client, cancel.handle
        );
        return vec![];
    }
    match server.find_handle_originator(cancel.handle) {
        HandleLookup::NotFound => {
            debug!(
                "Cancel from {:?} for handle {:?}: no matching scheduled entry",
                client, cancel.handle
            );
            vec![]
        }
        HandleLookup::ServerOrigin => {
            server.unauthorized_cancel_count = server.unauthorized_cancel_count.saturating_add(1);
            warn!(
                "Wire cancel rejected: client {:?} attempted to cancel server-origin handle {:?}",
                client, cancel.handle
            );
            vec![]
        }
        HandleLookup::ClientOrigin(originator) if originator != client => {
            server.unauthorized_cancel_count = server.unauthorized_cancel_count.saturating_add(1);
            warn!(
                "Wire cancel rejected: client {:?} attempted to cancel handle {:?} owned by {:?}",
                client, cancel.handle, originator
            );
            vec![]
        }
        HandleLookup::ClientOrigin(_) => {
            // Originator confirmed; forward to the reason-agnostic cancel.
            // `NotFound` here would indicate a TOCTOU (entry drained between
            // peek and remove), which is impossible inside `process` — both
            // calls run on the same `&mut ServerSubsystem` with no
            // intervening tick — but treat it the same as the not-found
            // branch above for safety.
            match server.cancel_scheduled(cancel.handle, CancellationReason::ClientRequested) {
                Ok(outputs) => outputs,
                Err(CancelError::NotFound { handle }) => {
                    debug!(
                        "Cancel from {:?} for handle {:?}: race-drained between peek and remove",
                        client, handle
                    );
                    vec![]
                }
            }
        }
    }
}

/// Outcome of the apply-pending-power-topology pass. Mirrors
/// [`AppliedMutationsOutcome`] for the power-topology wire family. Every
/// applied request (including any with per-op failures) goes to
/// `applied`, which is broadcast in `SendTick.power_topology_applied`.
/// `rejections` is retained as an extension point but is always empty
/// on the best-effort apply path.
struct AppliedPowerTopologyOutcome {
    applied: Vec<AppliedPowerTopology>,
    rejections: Vec<ServerOutput>,
}

/// Apply all power-topology requests scheduled for the current tick
/// (before `universe.run()`). Sibling to `apply_pending_mutations_impl`.
///
/// `power_sink` fires once per successfully-applied request with
/// `(world_id, &affected_factories)`. Listen-host wires this into its
/// client-side factory-cache sync so an observed factory's
/// `power_satisfaction` reflects the post-apply state on the same tick
/// as the server.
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
            };
        }
    };

    let mut applied = Vec::with_capacity(requests.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for req in requests {
        // World may have been removed between schedule and apply (worlds
        // are declared non-removable today, but the defensive check costs
        // nothing and protects against future world-removal without a
        // pipeline rewrite). Server-origin entries that hit this path
        // get a `BroadcastMutationCancelled(ApplyFailed)` so clients can
        // detect desync and run debug breadcrumbs; client-origin entries
        // fall through silently (the client's local apply will fail the
        // same way deterministically).
        let handle = req.wire.handle;
        if universe.world(req.wire.world_id).is_none() {
            warn!(
                "Power-topology request_id={} handle={:?} scheduled for missing world {:?} at tick {}",
                req.wire.request_id, handle, req.wire.world_id, apply_tick,
            );
            server.index_transition_failed(handle, apply_tick);
            if req.originator.is_none() {
                rejections.push(ServerOutput::BroadcastMutationCancelled(
                    MutationCancelled {
                        handle,
                        reason: CancellationReason::ApplyFailed,
                    },
                ));
            }
            continue;
        }

        let mut world_mut = universe
            .world_mut(req.wire.world_id)
            .expect("world liveness rechecked above");
        let result = apply_power_topology_ops(&mut world_mut, &req.wire.ops);
        let op_failures = result.op_failures;
        if !result.affected_factories.is_empty() {
            power_sink(req.wire.world_id, &result.affected_factories);
        }

        debug!(
            "Applied power-topology request_id={} on world {:?} at tick {} ({} failures)",
            req.wire.request_id,
            req.wire.world_id,
            apply_tick,
            op_failures.len(),
        );

        server.index_transition_applied(
            handle,
            AppliedMappings::PowerTopology(result.id_mappings.clone()),
            apply_tick,
        );
        applied.push(AppliedPowerTopology {
            request_id: req.wire.request_id,
            world_id: req.wire.world_id,
            ops: req.wire.ops,
            op_metadata: req.wire.op_metadata,
            id_mappings: result.id_mappings,
            op_failures,
        });
    }

    AppliedPowerTopologyOutcome {
        applied,
        rejections,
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
    } = apply_pending_power_topology_impl(universe, server, power_sink);

    // Run the simulation
    universe.run();
    let current = universe.current_tick();

    // Per-tick handle-index GC. One tick-based retention window
    // ([`factory_protocol::LIVENESS_TIMEOUT_TICKS`]) covers both
    // client-origin and server-origin terminal entries; same policy
    // the client runs against its own `handle_mappings` mirror in
    // `factory-client::mutation_pump::gc_handle_mappings`, so both
    // participants prune identically.
    server.gc_handle_index(current);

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
    // Power-topology apply path has no "whole-batch reject" signal anymore;
    // `power_topology_rejections` is always empty on this path. Kept for
    // future use (e.g., if a request targets a missing world at apply
    // time and we want to route that back to the originator).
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
        // Copy out the small per-mutation descriptors so the match arms
        // below can still report context after `mutation` is moved into
        // `apply_single_mutation` (which consumes the `operations` /
        // `operation_metadata` Vecs to avoid a redundant clone).
        let handle = mutation.wire.handle;
        let request_id = mutation.wire.request_id;
        let segment_id = mutation.wire.segment_id;
        let originator = mutation.originator;
        let result = apply_single_mutation(
            universe,
            &server.handle_index,
            &server.handle_alias,
            mutation,
            cache_sink,
        );

        match result {
            Ok(applied_mutation) => {
                debug!(
                    "Applied mutation request_id={} on segment {:?} at tick {}",
                    request_id, segment_id, apply_tick
                );
                // Clone is intentional: two independent owners with
                // incompatible lifetimes — the broadcast (moved into
                // `applied` below → eventually `SendTick.mutations_applied`,
                // consumed at tick-send) and the handle index (retained
                // across ticks until GC for cross-batch ref resolution).
                // `Arc<IdMappings>` on the wire would remove this, but
                // is a wire break deferred to a future phase. `IdMappings`
                // is ~8 Vec allocations per batch; negligible at realistic
                // batch sizes.
                server.index_transition_applied(
                    handle,
                    AppliedMappings::Segment(applied_mutation.id_mappings.clone()),
                    apply_tick,
                );
                applied.push(applied_mutation);
            }
            Err(error_kind) => {
                // Expected path: apply-time validation caught a race between
                // two in-flight mutations, or the target segment was removed
                // after scheduling. Route back to the originating client as
                // a structured `MutationRejected` (mirrors schedule-time
                // rejection); non-originators receive nothing. Server-origin
                // mutations have no originator to route to — emit a
                // `BroadcastMutationCancelled(ApplyFailed)` so every client
                // at least sees a terminal event for the handle (useful for
                // desync detection if a client's local apply succeeded and
                // for game-layer debug breadcrumbs).
                debug!(
                    "Scheduled mutation request_id={} handle={:?} rejected at apply time: {:?}",
                    request_id, handle, error_kind
                );
                server.index_transition_failed(handle, apply_tick);
                match originator {
                    Some(originator) => {
                        rejections.push(ServerOutput::RejectMutation {
                            client: originator,
                            rejection: MutationRejected {
                                request_id,
                                error: error_kind,
                            },
                        });
                    }
                    None => {
                        rejections.push(ServerOutput::BroadcastMutationCancelled(
                            MutationCancelled {
                                handle,
                                reason: CancellationReason::ApplyFailed,
                            },
                        ));
                    }
                }
            }
        }
    }

    AppliedMutationsOutcome {
        applied,
        rejections,
    }
}

// =============================================================================
// Cross-batch ref resolver adapter
// =============================================================================
//
// The resolver itself lives in [`factory_protocol::resolver`] so both
// server and client can run the same code against their own
// handle-mappings mirror (Path A lockstep). The server's view bridges
// the full per-handle lifecycle enum (`HandleIndexEntry`) to the
// trait's narrower `Applied { Segment(..) }` projection.

/// Narrow read-only view over the server's handle index, adapting it to
/// the [`factory_protocol::resolver::HandleMappingLookup`] trait. Wraps
/// `&HashMap<_, _>` rather than implementing the trait on the raw map
/// directly (orphan rule: both `HashMap` and `ScheduledMutationHandle`
/// are foreign; `HandleIndexEntry` alone doesn't satisfy coherence).
///
/// Carries the alias map alongside the index so cross-batch refs against a
/// bound handle (see `handle_bindings` on `schedule_server_mutation`)
/// resolve via a single indirection to the authoritative server-origin
/// entry. Single-hop only; install-time validation forbids alias→alias
/// chains.
struct HandleIndexView<'a> {
    index: &'a HashMap<ScheduledMutationHandle, HandleIndexEntry>,
    aliases: &'a HashMap<ScheduledMutationHandle, HandleAliasEntry>,
}

impl factory_protocol::resolver::HandleMappingLookup for HandleIndexView<'_> {
    fn get_applied_mappings(&self, handle: ScheduledMutationHandle) -> Option<&IdMappings> {
        // Direct hit: the handle is the authoritative index key (client-
        // origin handle, or server-origin not indirected through an alias).
        if let Some(HandleIndexEntry::Applied {
            mappings: AppliedMappings::Segment(m),
            ..
        }) = self.index.get(&handle)
        {
            return Some(m);
        }
        // Alias hit: bound handle → follow to the server-origin target
        // and re-project its Applied mappings. Target may still be
        // Scheduled/Failed or already GC'd; both return None here and
        // surface as `UnresolvedHandle` at the ref's apply time.
        if let Some(alias) = self.aliases.get(&handle)
            && let Some(HandleIndexEntry::Applied {
                mappings: AppliedMappings::Segment(m),
                ..
            }) = self.index.get(&alias.target)
        {
            return Some(m);
        }
        None
    }
}

fn apply_single_mutation(
    universe: &mut Universe,
    handle_index: &HashMap<ScheduledMutationHandle, HandleIndexEntry>,
    handle_alias: &HashMap<ScheduledMutationHandle, HandleAliasEntry>,
    mutation: ScheduledMutation,
    cache_sink: &mut dyn FnMut(SegmentId, &CommitResult),
) -> Result<AppliedMutation, MutationErrorKind> {
    let ScheduledMutation {
        wire,
        originator: _,
    } = mutation;
    let MutationScheduled {
        request_id,
        handle,
        segment_id,
        operations,
        operation_metadata,
        ..
    } = wire;

    // `AppliedMutation.operations` echoes the pre-rewrite ops back to
    // clients so each participant can run the resolver independently
    // against its own mirror (Path A lockstep). Clone once here so
    // `operations` can be rewritten in place below without losing the
    // pre-rewrite form.
    let broadcast_operations = operations.clone();
    let mut operations = operations;

    // Cross-batch resolver pre-pass. Walks every op's ref fields; for
    // each `PendingInScheduled { handle, op_index }`, looks up the
    // referenced handle in the index and rewrites the ref to
    // `Existing { id, generation }` using the stored `IdMappings`.
    // Unresolvable refs surface as per-op `UnresolvedHandle` failures
    // and the containing op is filtered from the effective batch.
    let unresolved_failures = factory_protocol::resolver::resolve_cross_batch_refs(
        &mut operations,
        &HandleIndexView {
            index: handle_index,
            aliases: handle_alias,
        },
    );
    let unresolved_op_indices: std::collections::HashSet<usize> = unresolved_failures
        .iter()
        .map(|(idx, _)| *idx as usize)
        .collect();

    // Collect per-op wire-validation failures instead of short-circuiting:
    // the wire path's contract is to apply what succeeds and report
    // per-op failures. A single stale ref must not abort the whole batch.
    //
    // Validator runs against the now-rewritten ops so cross-batch refs
    // get their generation claim checked like any other `Existing` ref.
    let wire_failures = collect_wire_validation_failures(universe, segment_id, &operations);

    // `SegmentMissing` is not a per-op failure; it aborts regardless.
    if wire_failures
        .iter()
        .any(|e| matches!(e, WireValidationError::SegmentMissing))
    {
        return Err(wire_validation_error_to_kind(
            WireValidationError::SegmentMissing,
            segment_id,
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

    // Filter ops to just the non-stale, resolved ones.
    //
    // Pending-ID numbering caveat: wire pending IDs are per-kind
    // (`PendingFactoryId(N)` = N-th `AddFactory` in the batch). Most
    // `Add*` variants carry no refs to validate, so filtering can't
    // strike them — pending IDs stay aligned. The exceptions are
    // `AddEdge` (endpoint refs) and `AddTank` (fluid-node ref): the
    // resolver *does* match those variants in `op_has_cross_batch_ref`
    // (`factory_protocol::resolver`), so an unresolvable cross-batch ref
    // on either will drop the op, shifting `PendingBeltId` /
    // `PendingFluidTankId` numbering for every subsequent op that
    // references them. TODO: remap `Pending(N)` refs after the filter
    // so dropped ops don't renumber survivors. Any NEW wire op that
    // carries refs on its `Add*` variant must either update that remap
    // or live with a known silent-renumbering hazard on partial failure.
    let effective_ops: Vec<MutationOp> = operations
        .into_iter()
        .enumerate()
        .filter(|(i, _)| !stale_op_indices.contains(i) && !unresolved_op_indices.contains(i))
        .map(|(_, op)| op)
        .collect();

    let result = universe.mutate_segment(segment_id, |m| {
        apply_ops_to_mutation(m, &effective_ops);
    });

    let (commit_result, builder_failures): (
        factory_core::world::CommitResult,
        Vec<(usize, factory_core::world::OperationFailure)>,
    ) = match result {
        Some(Ok(r)) => (r, Vec::new()),
        Some(Err(cf)) => (cf.partial_result, cf.failures),
        None => {
            return Err(MutationErrorKind::NodeNotFound {
                description: format!("segment {:?} not found at apply time", segment_id),
            });
        }
    };

    // Fire the sink before extracting id_mappings/item_loss.
    cache_sink(segment_id, &commit_result);
    let id_mappings = factory_protocol::mutation::build_id_mappings(&commit_result);
    // Collect per-op failures from both sources: wire-validation stale
    // refs (pre-pass) and builder-time commit failures (direct errors +
    // dependency cascades).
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
    operation_failures.extend(builder_failures.iter().map(|(idx, failure)| {
        (
            *idx as u32,
            OperationFailureInfo {
                reason: failure.error.to_string(),
                is_dependency_failure: failure.kind
                    == factory_core::world::FailureKind::DependencyFailed,
            },
        )
    }));
    // Cross-batch unresolved refs (B3) — third per-op-failure source,
    // parallel to wire-stale + builder failures.
    operation_failures.extend(unresolved_failures.into_iter().map(|(idx, kind)| {
        (
            idx,
            OperationFailureInfo {
                reason: format!("{kind:?}"),
                is_dependency_failure: false,
            },
        )
    }));
    Ok(AppliedMutation {
        request_id,
        handle,
        segment_id,
        operations: broadcast_operations,
        operation_metadata,
        id_mappings,
        item_loss: commit_result.item_loss,
        operation_failures,
    })
}

fn collect_incoming_flights(_segments: &[SegmentId]) -> Vec<DroneFlightSchedule> {
    // TODO: Collect cross-segment drone flights destined for these segments
    vec![]
}

/// Liveness enforcement: check all clients against
/// [`LIVENESS_TIMEOUT_TICKS`] and emit `DisconnectClient` for those that
/// have gone silent. Single drift formula regardless of sync state:
/// `AwaitingResync` clients had their `acked_tick` reset to the
/// snapshot-send tick in [`handle_client_request_resync_impl`], so the
/// grace window for snapshot-apply flows through the same liveness
/// check. No speculative resync — resync is strictly client-initiated
/// via [`ServerInput::ClientRequestResync`].
fn check_client_drift_impl(
    _universe: &Universe,
    server: &mut ServerSubsystem,
    current: Ticks,
) -> Vec<ServerOutput> {
    let mut outputs = Vec::new();

    for (&handle, state) in &server.clients {
        let drift = current.saturating_sub(state.acked_tick);
        if drift > LIVENESS_TIMEOUT_TICKS {
            let reason_detail = match state.sync_state {
                ClientSyncState::Healthy => "no ack",
                ClientSyncState::AwaitingResync => "no post-snapshot ack",
            };
            warn!(
                "Client {:?} silent for {} ticks ({}), exceeding liveness timeout {}; \
                 disconnecting",
                handle, drift, reason_detail, LIVENESS_TIMEOUT_TICKS
            );
            outputs.push(ServerOutput::DisconnectClient {
                client: handle,
                reason: format!(
                    "liveness timeout: {reason_detail} within {LIVENESS_TIMEOUT_TICKS} ticks",
                ),
            });
        }
    }

    // Remove timed-out clients so `DisconnectClient` is not re-emitted each tick.
    // The transport layer may also send `ClientDisconnected` (which is idempotent).
    // We collect the to-cancel list first, then drive the cancels outside the
    // `&outputs` borrow scope.
    let timed_out_clients: Vec<ClientHandle> = outputs
        .iter()
        .filter_map(|output| match output {
            ServerOutput::DisconnectClient { client, .. } => Some(*client),
            _ => None,
        })
        .collect();
    for client in timed_out_clients {
        server.clients.remove(&client);
        outputs.extend(server.cancel_client_handles(client));
    }

    outputs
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
                handle_prefix,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(assigned_segments.len(), 1);
                assert_eq!(*initial_tick, 0);
                assert_ne!(*handle_prefix, 0, "client handle prefix must be non-zero");
            }
            _ => panic!("Expected SendWelcome"),
        }
        match &outputs[1] {
            ServerOutput::SendUniverseSnapshot {
                client,
                snapshot,
                pending_mutations,
                pending_power_topology,
                handle_id_mappings,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(snapshot.current_tick, 0);
                assert!(pending_mutations.is_empty());
                assert!(pending_power_topology.is_empty());
                assert!(handle_id_mappings.is_empty());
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
                handle: None,
                segment_id: SegmentId::new(0, 0),
                operations: vec![],
                operation_metadata: vec![],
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
                handle: None,
                segment_id: SegmentId::new(99, 0), // Not assigned
                operations: vec![],
                operation_metadata: vec![],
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
                handle: None,
                segment_id: seg,
                operations: vec![],
                operation_metadata: vec![],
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
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                assert_eq!(scheduled.request_id, 42);
                assert_eq!(scheduled.segment_id, segment_id);
                assert_eq!(scheduled.operations.len(), 1);
                assert_eq!(scheduled.accepted_at_tick, subsystem.current_tick());
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 1);
            }
            _ => panic!("Expected BroadcastMutationScheduled"),
        }

        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    // =========================================================================
    // Server-origin scheduling
    // =========================================================================

    #[test]
    fn min_apply_latency_floor_affects_both_families() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(4));

        let mutation_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
            },
        });
        match &mutation_outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 4);
            }
            other => panic!("expected BroadcastMutationScheduled, got {:?}", other),
        }

        let power_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: PowerTopologyRequest {
                request_id: 2,
                handle: None,
                world_id: factory_types::WorldId(0),
                ops: vec![],
                op_metadata: vec![],
            },
        });
        match &power_outputs[0] {
            ServerOutput::BroadcastPowerTopologyScheduled(scheduled) => {
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 4);
            }
            other => panic!("expected BroadcastPowerTopologyScheduled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_mutation_broadcasts_with_origin_server() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        let current = subsystem.current_tick();

        let (handle, outputs) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                3,
                vec![],
            )
            .unwrap();

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                assert_eq!(scheduled.handle, handle);
                assert!(matches!(scheduled.origin, ScheduledMutationOrigin::Server));
                assert_eq!(scheduled.request_id, 0);
                assert_eq!(scheduled.apply_at_tick, current + 3);
            }
            other => panic!("expected BroadcastMutationScheduled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    #[test]
    fn server_origin_power_topology_broadcasts_with_origin_server() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let current = subsystem.current_tick();

        let (handle, outputs) = subsystem
            .schedule_server_power_topology(factory_types::WorldId(0), vec![], vec![], 2, vec![])
            .unwrap();

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastPowerTopologyScheduled(scheduled) => {
                assert_eq!(scheduled.handle, handle);
                assert!(matches!(scheduled.origin, ScheduledMutationOrigin::Server));
                assert_eq!(scheduled.request_id, 0);
                assert_eq!(scheduled.apply_at_tick, current + 2);
            }
            other => panic!("expected BroadcastPowerTopologyScheduled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_below_floor_delay_clamps_up() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        let current = subsystem.current_tick();

        let (_handle, outputs) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                1, // below floor
                vec![],
            )
            .unwrap();

        match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => {
                // Clamped up to the floor, not the caller's 1.
                assert_eq!(scheduled.apply_at_tick, current + 5);
            }
            other => panic!("expected BroadcastMutationScheduled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_unknown_world_errors() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let err = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(99),
                segment_id,
                vec![],
                vec![],
                1,
                vec![],
            )
            .unwrap_err();
        assert!(matches!(
            err,
            ScheduleError::WorldNotFound {
                world_id: factory_types::WorldId(99),
            }
        ));
    }

    #[test]
    fn server_origin_unknown_segment_errors() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let err = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                SegmentId::new(123, 0),
                vec![],
                vec![],
                1,
                vec![],
            )
            .unwrap_err();
        assert!(matches!(err, ScheduleError::SegmentNotFound { .. }));
    }

    #[test]
    fn cancel_scheduled_removes_entry_and_broadcasts() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        // Schedule a server-origin mutation.
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                5,
                vec![],
            )
            .unwrap();
        assert_eq!(subsystem.pending_mutation_count(), 1);

        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastMutationCancelled(msg) => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ServerRequested));
            }
            other => panic!("expected BroadcastMutationCancelled, got {:?}", other),
        }
        assert_eq!(
            subsystem.pending_mutation_count(),
            0,
            "cancelled entry must leave the queue"
        );
    }

    #[test]
    fn cancel_scheduled_unknown_handle_returns_not_found() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let err = subsystem
            .cancel_scheduled(ScheduledMutationHandle(999))
            .unwrap_err();
        assert!(matches!(err, CancelError::NotFound { .. }));
    }

    #[test]
    fn cancel_after_apply_returns_not_found() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        // Default floor is 1, so mutation applies on next tick.
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                1,
                vec![],
            )
            .unwrap();
        // Advance past apply_at_tick so the scheduled entry drains.
        subsystem.force_tick();
        let err = subsystem.cancel_scheduled(handle).unwrap_err();
        assert!(matches!(err, CancelError::NotFound { .. }));
    }

    #[test]
    fn cancel_power_topology_removes_entry() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(3));
        let (handle, _) = subsystem
            .schedule_server_power_topology(factory_types::WorldId(0), vec![], vec![], 3, vec![])
            .unwrap();
        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        match &outputs[0] {
            ServerOutput::BroadcastMutationCancelled(msg) => {
                assert_eq!(msg.handle, handle);
            }
            other => panic!("expected BroadcastMutationCancelled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_apply_failure_broadcasts_apply_failed_cancel() {
        // Schedule a server-origin mutation, then remove the segment
        // out from under it via direct universe access. At apply time
        // `apply_single_mutation` returns `Err(SegmentMissing)`; the
        // apply path emits `BroadcastMutationCancelled(ApplyFailed)` for
        // every client instead of the (absent) originator
        // `RejectMutation` route.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        // Default floor = 1, so delay=1 schedules for apply_at_tick = 1
        // and a single force_tick drains it.

        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                1,
                vec![],
            )
            .unwrap();

        // Remove the segment before the apply tick so the drain hits
        // the `Err(SegmentMissing)` branch deterministically.
        {
            let universe = subsystem.host.universe_mut();
            assert!(universe.remove_segment(segment_id));
        }

        let outputs = subsystem.force_tick();
        assert!(
            outputs.iter().any(|o| matches!(
                o,
                ServerOutput::BroadcastMutationCancelled(MutationCancelled {
                    handle: h,
                    reason: CancellationReason::ApplyFailed,
                }) if *h == handle
            )),
            "expected BroadcastMutationCancelled(ApplyFailed) for handle {:?}, got {:?}",
            handle,
            outputs
        );
    }

    #[test]
    fn client_cancel_input_routes_through_server_input() {
        // The originator-cancels-own-handle happy path through the
        // wire-input router. Pre-9a this test scheduled server-origin then
        // had ClientHandle(1) cancel; that path now routes to the silent-
        // drop branch (server-origin handles are not wire-cancellable).
        // Updated to a client-origin schedule so this remains a positive
        // routing test for the originator-match branch.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        let scheduled_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => scheduled.handle,
            other => panic!("expected BroadcastMutationScheduled, got {:?}", other),
        };

        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastMutationCancelled(msg) => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ClientRequested));
            }
            other => panic!("expected BroadcastMutationCancelled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_mutation_count(), 0);
        assert_eq!(subsystem.unauthorized_cancel_count(), 0);
    }

    #[test]
    fn wire_cancel_from_non_originator_silently_drops() {
        // Client A schedules a mutation; client B attempts to cancel
        // it via the wire. The ownership gate rejects: empty outputs,
        // entry retained, diagnostic counter bumped.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        // setup_with_segment registers ClientHandle(1); add a second client.
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(2),
            worlds: vec![factory_types::WorldId(0)],
        });

        let scheduled_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastMutationScheduled(scheduled) => scheduled.handle,
            other => panic!("expected BroadcastMutationScheduled, got {:?}", other),
        };
        assert_eq!(subsystem.pending_mutation_count(), 1);

        // Client B (non-originator) tries to cancel.
        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(2),
            cancel: CancelScheduledMutation { handle },
        });
        assert!(
            outputs.is_empty(),
            "unauthorized wire cancel should produce no outputs, got {:?}",
            outputs
        );
        assert_eq!(
            subsystem.pending_mutation_count(),
            1,
            "scheduled entry should remain after unauthorized cancel"
        );
        assert_eq!(subsystem.unauthorized_cancel_count(), 1);
    }

    #[test]
    fn wire_cancel_for_server_origin_handle_silently_drops() {
        // Server-origin handles are not cancellable from the wire, even
        // when the requester is a registered client. The in-process
        // ServerSubsystem::cancel_scheduled path remains the only way to
        // cancel them.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                5,
                vec![],
            )
            .unwrap();
        assert_eq!(subsystem.pending_mutation_count(), 1);

        // Wire cancel from a registered client — should be dropped.
        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle },
        });
        assert!(
            outputs.is_empty(),
            "wire cancel of server-origin handle should produce no outputs, got {:?}",
            outputs
        );
        assert_eq!(
            subsystem.pending_mutation_count(),
            1,
            "server-origin entry should remain after wire-cancel attempt"
        );
        assert_eq!(subsystem.unauthorized_cancel_count(), 1);

        // In-process cancel (e.g. via DedicatedServer::cancel_scheduled)
        // still works and broadcasts as ServerRequested.
        let in_process = subsystem.cancel_scheduled(handle).unwrap();
        assert_eq!(in_process.len(), 1);
        match &in_process[0] {
            ServerOutput::BroadcastMutationCancelled(msg) => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ServerRequested));
            }
            other => panic!("expected BroadcastMutationCancelled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_mutation_count(), 0);
        assert_eq!(
            subsystem.unauthorized_cancel_count(),
            1,
            "in-process cancel must not bump the diagnostic counter"
        );
    }

    #[test]
    fn wire_cancel_power_topology_unauthorized() {
        // Symmetric to wire_cancel_from_non_originator_silently_drops, but
        // for the power-topology scheduled queue.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(2),
            worlds: vec![factory_types::WorldId(0)],
        });

        let scheduled_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: PowerTopologyRequest {
                request_id: 1,
                handle: None,
                world_id: factory_types::WorldId(0),
                ops: vec![],
                op_metadata: vec![],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastPowerTopologyScheduled(scheduled) => scheduled.handle,
            other => panic!("expected BroadcastPowerTopologyScheduled, got {:?}", other),
        };
        assert_eq!(subsystem.pending_power_topology_count(), 1);

        // Client B tries to cancel client A's power-topology handle.
        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(2),
            cancel: CancelScheduledMutation { handle },
        });
        assert!(
            outputs.is_empty(),
            "unauthorized wire cancel should produce no outputs, got {:?}",
            outputs
        );
        assert_eq!(
            subsystem.pending_power_topology_count(),
            1,
            "scheduled power-topology entry should remain after unauthorized cancel"
        );
        assert_eq!(subsystem.unauthorized_cancel_count(), 1);
    }

    #[test]
    fn wire_cancel_power_topology_from_originator_works() {
        // Symmetric positive case for the power-topology family —
        // client_cancel_input_routes_through_server_input covers the
        // mutation family, this covers power-topology.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        let scheduled_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: PowerTopologyRequest {
                request_id: 1,
                handle: None,
                world_id: factory_types::WorldId(0),
                ops: vec![],
                op_metadata: vec![],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastPowerTopologyScheduled(scheduled) => scheduled.handle,
            other => panic!("expected BroadcastPowerTopologyScheduled, got {:?}", other),
        };
        assert_eq!(subsystem.pending_power_topology_count(), 1);

        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastMutationCancelled(msg) => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ClientRequested));
            }
            other => panic!("expected BroadcastMutationCancelled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_power_topology_count(), 0);
        assert_eq!(subsystem.unauthorized_cancel_count(), 0);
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
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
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
        // On the dedicated-server path the sink is a no-op, so this
        // test is the only place the wiring is exercised. If this test
        // breaks, ListenHost's cache-sync correctness breaks with it.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 7,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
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
    fn min_apply_latency_floor_delays_apply() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Set a 3-tick apply-latency floor
        subsystem.set_min_apply_latency(Some(3));

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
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
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(100, cfg),
                }],
                operation_metadata: vec![],
            },
        });
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(200, cfg),
                }],
                operation_metadata: vec![],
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
                handle: None,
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
    // Client-origin handle assignment
    // =========================================================================

    #[test]
    fn client_supplied_handle_echoes_through_broadcast() {
        // Happy-path B1 — client pre-assigns a handle with its own prefix
        // and the server accepts it unchanged.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let supplied = factory_protocol::ScheduledMutationHandle::new(prefix, 42);

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 7,
                handle: Some(supplied),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => {
                assert_eq!(m.handle, supplied, "server echoed client's exact handle");
                assert_eq!(m.handle.prefix(), prefix);
                assert_eq!(m.handle.seq(), 42);
            }
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        }
    }

    #[test]
    fn client_supplied_handle_foreign_prefix_rejected() {
        // Prefix-spoofing rejection — client A submits a handle whose
        // prefix matches client B's assignment (or any non-self value) →
        // server rejects with HandleUnauthorized, no broadcast.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let expected = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let foreign = factory_protocol::ScheduledMutationHandle::new(expected + 1, 0);

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 9,
                handle: Some(foreign),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectMutation { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 9);
                match &rejection.error {
                    MutationErrorKind::HandleUnauthorized {
                        handle,
                        expected_prefix,
                    } => {
                        assert_eq!(*handle, foreign);
                        assert_eq!(*expected_prefix, expected);
                    }
                    other => panic!("expected HandleUnauthorized, got {other:?}"),
                }
            }
            other => panic!("expected RejectMutation, got {other:?}"),
        }
    }

    #[test]
    fn client_supplied_handle_prefix_zero_rejected() {
        // Prefix 0 is reserved for server-origin — clients must never be
        // able to pretend they're the server.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let zero_handle = factory_protocol::ScheduledMutationHandle::new(
            factory_protocol::SERVER_ORIGIN_PREFIX,
            1,
        );

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 11,
                handle: Some(zero_handle),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        assert!(matches!(
            &outputs[0],
            ServerOutput::RejectMutation {
                rejection: MutationRejected {
                    error: MutationErrorKind::HandleUnauthorized { .. },
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn client_handle_none_falls_back_to_server_allocation() {
        // `None` is the fallback path: server allocates a handle from
        // the reserved server-origin (prefix 0) range. Every pre-welcome
        // / test / standalone call path relies on this.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 0,
                handle: None,
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => {
                assert!(
                    m.handle.is_server_allocated(),
                    "None fallback should produce a server-origin (prefix-0) handle"
                );
            }
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        }
    }

    #[test]
    fn power_topology_client_supplied_handle_foreign_prefix_rejected() {
        // Power-topology sibling of the mutation-side prefix test.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let expected = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let foreign = factory_protocol::ScheduledMutationHandle::new(expected + 100, 0);

        let outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: PowerTopologyRequest {
                request_id: 5,
                handle: Some(foreign),
                world_id: factory_types::WorldId(0),
                ops: vec![],
                op_metadata: vec![],
            },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectPowerTopology { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 5);
                assert!(matches!(
                    &rejection.error,
                    PowerTopologyErrorKind::HandleUnauthorized { .. }
                ));
            }
            other => panic!("expected RejectPowerTopology, got {other:?}"),
        }
    }

    #[test]
    fn client_welcome_carries_server_assigned_prefix() {
        // The welcome output must expose the client's assigned prefix
        // so the transport can plumb it into `NetworkedClient::set_handle_prefix`.
        let mut subsystem = DedicatedServer::empty();
        let outputs = subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(1),
            worlds: vec![factory_types::WorldId(0)],
        });
        match &outputs[0] {
            ServerOutput::SendWelcome { handle_prefix, .. } => {
                assert_ne!(
                    *handle_prefix, 0,
                    "prefix 0 must never be assigned to a client"
                );
                assert_eq!(
                    *handle_prefix,
                    subsystem
                        .sidecar()
                        .client_handle_prefix(ClientHandle(1))
                        .expect("registered"),
                    "welcome prefix must match the server's stored value for this client",
                );
            }
            other => panic!("expected SendWelcome, got {other:?}"),
        }
    }

    // =========================================================================
    // Per-handle index lifecycle
    // =========================================================================

    #[test]
    fn handle_index_tracks_scheduled_then_applied() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        };
        // Right after schedule: index reflects Scheduled state.
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Scheduled { .. })
        ));

        let _ = subsystem.force_tick();
        // Post-apply: transitioned to Applied.
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Applied { .. })
        ));
    }

    #[test]
    fn handle_index_drops_entry_on_cancel() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        };

        let _ = subsystem
            .cancel_scheduled(handle)
            .expect("cancel scheduled");
        assert!(subsystem.sidecar().handle_index_entry(handle).is_none());
    }

    #[test]
    fn handle_index_gc_on_tick() {
        // Handle-index GC is now per-tick against a shared
        // `LIVENESS_TIMEOUT_TICKS` retention window (was ack-driven
        // before review 1.2). Verify: an applied handle survives
        // ticks within the window and gets pruned once we advance
        // past it.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        };

        let _ = subsystem.force_tick();
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Applied { .. })
        ));

        // Still within retention window (< LIVENESS_TIMEOUT_TICKS past
        // applied_at_tick). Even with acks, the entry stays.
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: 1,
        });
        assert!(
            matches!(
                subsystem.sidecar().handle_index_entry(handle),
                Some(HandleIndexEntry::Applied { .. })
            ),
            "retention window protects the entry regardless of ack state"
        );

        // Advance past the retention window. GC runs at the end of
        // `execute_tick_impl`, so ticking forward past
        // `LIVENESS_TIMEOUT_TICKS` drops the entry.
        for _ in 0..(factory_protocol::LIVENESS_TIMEOUT_TICKS + 2) {
            let _ = subsystem.force_tick();
        }
        assert!(
            subsystem.sidecar().handle_index_entry(handle).is_none(),
            "tick-based GC should drop terminal entries past retention window"
        );
    }

    #[test]
    fn handle_index_dropped_on_disconnect() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(10));

        // Three handles in flight for client 1.
        let mut handles = Vec::new();
        for rid in 1..=3u64 {
            let outputs = subsystem.process(ServerInput::ClientMutation {
                client: ClientHandle(1),
                request: MutationRequest {
                    request_id: rid,
                    handle: None,
                    segment_id,
                    operations: vec![],
                    operation_metadata: vec![],
                },
            });
            if let ServerOutput::BroadcastMutationScheduled(m) = &outputs[0] {
                handles.push(m.handle);
            } else {
                panic!("expected schedule");
            }
        }
        for h in &handles {
            assert!(subsystem.sidecar().handle_index_entry(*h).is_some());
        }

        let outputs = subsystem.process(ServerInput::ClientDisconnected {
            client: ClientHandle(1),
        });
        // Every scheduled handle must emit a BroadcastMutationCancelled
        // so non-originator clients tear down pre-apply animations. A
        // prior shape silently dropped index entries but left
        // `pending_mutations` entries, triggering apply-time "unknown
        // handle" paths — the broadcast is the regression guard.
        let cancel_broadcasts: Vec<_> = outputs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::BroadcastMutationCancelled(m) => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(
            cancel_broadcasts.len(),
            handles.len(),
            "disconnect must emit one MutationCancelled per scheduled handle"
        );
        let cancelled_handles: std::collections::HashSet<_> =
            cancel_broadcasts.iter().map(|m| m.handle).collect();
        for h in &handles {
            assert!(cancelled_handles.contains(h));
            assert!(subsystem.sidecar().handle_index_entry(*h).is_none());
        }
        // All pending queues drained — no orphan entries that would hit
        // `index_transition_applied`'s unknown-handle path at apply time.
        assert_eq!(subsystem.sidecar().pending_mutation_count(), 0);
    }

    #[test]
    fn duplicate_handle_submission_rejected() {
        // Regression guard: a prior shape silently overwrote the
        // existing index entry in release builds on duplicate handle
        // submission.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let h = factory_protocol::ScheduledMutationHandle::new(prefix, 42);

        // First submission succeeds.
        let _ = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: Some(h),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        assert!(subsystem.sidecar().handle_index_entry(h).is_some());

        // Second submission with the same handle — must reject.
        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: Some(h),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        match &outputs[0] {
            ServerOutput::RejectMutation { rejection, .. } => {
                assert!(matches!(
                    rejection.error,
                    MutationErrorKind::HandleInUse { .. }
                ));
            }
            other => panic!("expected RejectMutation(HandleInUse), got {other:?}"),
        }
    }

    // Note: the "server-origin handles can't alias client prefixes"
    // invariant is covered by
    // `client_handle_none_falls_back_to_server_allocation` plus the
    // fact that `allocate_handle` constructs handles as
    // `ScheduledMutationHandle::new(SERVER_ORIGIN_PREFIX, seq)` with a
    // `u32` seq counter. A 2^32-allocation test is impractical; the
    // type-level construction is the enforcement mechanism.

    // =========================================================================
    // Cross-batch refs via PendingInScheduled
    // =========================================================================

    /// Happy path: batch 1 adds a factory; batch 2 (submitted before the
    /// client sees the `AppliedMutation`) references the pending
    /// entity via `FactoryIdRef::PendingInScheduled { handle, op_index }`
    /// and successfully sets a recipe on it.
    #[test]
    fn cross_batch_pending_in_scheduled_resolves_at_apply() {
        use factory_core::production::Recipe;
        use factory_core::world::FactoryIdRef;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Batch 1: schedule + apply AddFactory. Record its handle.
        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                operation_metadata: vec![None],
            },
        });
        let batch1_handle = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        };
        let _ = subsystem.force_tick();
        // Index now holds batch1 in Applied state with id_mappings.
        match subsystem.sidecar().handle_index_entry(batch1_handle) {
            Some(HandleIndexEntry::Applied { mappings, .. }) => match mappings {
                AppliedMappings::Segment(m) => {
                    assert_eq!(
                        m.factories.len(),
                        1,
                        "batch1 id_mappings should carry the AddFactory"
                    );
                }
                other => panic!("expected Segment mappings, got {other:?}"),
            },
            other => panic!("expected Applied state, got {other:?}"),
        }

        // Batch 2 references batch1's factory via PendingInScheduled.
        let recipe = Recipe {
            input_requirements: vec![],
            output_products: vec![],
            fluid_inputs: vec![],
            fluid_outputs: vec![],
            research_contributions: vec![],
        };
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: None,
                segment_id,
                operations: vec![MutationOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(batch1_handle, 0),
                    recipe,
                    ticks_per_cycle: 30,
                }],
                operation_metadata: vec![None],
            },
        });
        let tick_outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&tick_outputs);
        assert_eq!(applied.len(), 1, "batch2 should apply");
        assert!(
            applied[0].operation_failures.is_empty(),
            "cross-batch ref should resolve cleanly, got failures: {:?}",
            applied[0].operation_failures
        );
    }

    /// Unknown handle — batch 2 references a handle that never existed.
    /// Expected: `UnresolvedHandle` per-op failure.
    #[test]
    fn cross_batch_unknown_handle_surfaces_unresolved_failure() {
        use factory_core::production::Recipe;
        use factory_core::world::FactoryIdRef;

        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let bogus = factory_protocol::ScheduledMutationHandle::new(99, 99);

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(bogus, 0),
                    recipe: Recipe {
                        input_requirements: vec![],
                        output_products: vec![],
                        fluid_inputs: vec![],
                        fluid_outputs: vec![],
                        research_contributions: vec![],
                    },
                    ticks_per_cycle: 30,
                }],
                operation_metadata: vec![None],
            },
        });
        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied.len(), 1);
        assert_eq!(
            applied[0].operation_failures.len(),
            1,
            "should have a single per-op failure for the unresolved ref"
        );
        assert!(
            applied[0].operation_failures[0]
                .1
                .reason
                .contains("UnresolvedHandle"),
            "failure should name UnresolvedHandle: {:?}",
            applied[0].operation_failures[0]
        );
    }

    /// `op_index` out of range for the referenced handle's mappings.
    /// Batch 1 has exactly one `AddFactory`, batch 2 references
    /// `op_index: 5`. Expected: `UnresolvedHandle` per-op failure.
    #[test]
    fn cross_batch_op_index_out_of_range() {
        use factory_core::production::Recipe;
        use factory_core::world::FactoryIdRef;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                operation_metadata: vec![None],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            other => panic!("expected BroadcastMutationScheduled, got {other:?}"),
        };
        let _ = subsystem.force_tick();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: None,
                segment_id,
                operations: vec![MutationOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(batch1, 5),
                    recipe: Recipe {
                        input_requirements: vec![],
                        output_products: vec![],
                        fluid_inputs: vec![],
                        fluid_outputs: vec![],
                        research_contributions: vec![],
                    },
                    ticks_per_cycle: 30,
                }],
                operation_metadata: vec![None],
            },
        });
        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied[0].operation_failures.len(), 1);
        assert!(
            applied[0].operation_failures[0]
                .1
                .reason
                .contains("UnresolvedHandle"),
        );
    }

    /// Kind mismatch — batch 1 has an `AddRouter`, batch 2 references
    /// that op_index as a factory. Expected: `UnresolvedHandle` (the
    /// factories vec has no entry at op_index 0).
    #[test]
    fn cross_batch_kind_mismatch() {
        use factory_core::production::Recipe;
        use factory_core::world::{FactoryIdRef, RouterSpec};

        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddRouter {
                    spec: RouterSpec {
                        priority_input_count: 1,
                        rr_input_count: 0,
                        priority_output_count: 0,
                        rr_output_count: 1,
                    },
                }],
                operation_metadata: vec![None],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            _ => panic!(),
        };
        let _ = subsystem.force_tick();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: None,
                segment_id,
                operations: vec![MutationOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(batch1, 0),
                    recipe: Recipe {
                        input_requirements: vec![],
                        output_products: vec![],
                        fluid_inputs: vec![],
                        fluid_outputs: vec![],
                        research_contributions: vec![],
                    },
                    ticks_per_cycle: 30,
                }],
                operation_metadata: vec![None],
            },
        });
        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied[0].operation_failures.len(), 1);
        assert!(
            applied[0].operation_failures[0]
                .1
                .reason
                .contains("UnresolvedHandle"),
        );
    }

    /// Cancelled batch — batch 2 references a handle whose creating
    /// batch was cancelled before apply. Expected: `UnresolvedHandle`
    /// (cancel removed the entry from the handle index).
    #[test]
    fn cross_batch_cancelled_handle_surfaces_unresolved() {
        use factory_core::production::Recipe;
        use factory_core::world::FactoryIdRef;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                operation_metadata: vec![None],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastMutationScheduled(m) => m.handle,
            _ => panic!(),
        };
        let _ = subsystem.cancel_scheduled(batch1).expect("cancel");

        // Batch 2 references the cancelled handle. Use a smaller latency
        // for the second batch so it actually applies in this test.
        subsystem.set_min_apply_latency(Some(1));
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 2,
                handle: None,
                segment_id,
                operations: vec![MutationOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(batch1, 0),
                    recipe: Recipe {
                        input_requirements: vec![],
                        output_products: vec![],
                        fluid_inputs: vec![],
                        fluid_outputs: vec![],
                        research_contributions: vec![],
                    },
                    ticks_per_cycle: 30,
                }],
                operation_metadata: vec![None],
            },
        });
        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied[0].operation_failures.len(), 1);
        assert!(
            applied[0].operation_failures[0]
                .1
                .reason
                .contains("UnresolvedHandle"),
        );
    }

    // =========================================================================
    // handle_bindings — upper-layer-intercept continuity for server-origin
    // scheduling (alias map + validation + lifecycle sweeps)
    // =========================================================================

    /// Happy path: upper layer intercepts a client's conceptual batch 1 and
    /// defers it via `schedule_server_mutation` with a `handle_bindings`
    /// entry preserving the client's handle. The same client submits
    /// batch 2 (an `AddEdge` attaching a belt to the pending factory) via
    /// `ScheduledFactory { handle: h, op_index: 0 }`. At apply time the
    /// alias follows to the server-origin target's `IdMappings` and
    /// rewrites the belt's endpoint to the real `FactoryId` — matching
    /// the belt-on-pending-factory cascade pattern, extended across the
    /// upper-layer defer.
    #[test]
    fn server_origin_binding_resolves_cross_batch_ref() {
        use factory_core::world::mutation::{
            BeltEndpointRef, BufferedNodeRef, ConnectionTarget, PendingEdgeSpec,
        };
        use factory_types::PowerRole;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 7);

        // Batch 1 goes through the server-origin path with a binding on
        // client 1's handle `bound`. Default floor=1 → applies next tick.
        let (_server_handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                vec![None],
                1,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();
        assert!(
            subsystem.sidecar().handle_alias.contains_key(&bound),
            "alias must be installed under the bound handle"
        );

        // Drain batch 1; the server-origin entry transitions to Applied.
        let _ = subsystem.force_tick();

        // Client 1 now submits batch 2 referencing `bound` via the
        // scheduled-factory cross-batch ref, with a belt whose `from`
        // attaches to the (just-applied) factory.
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 101,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddEdge {
                    spec: PendingEdgeSpec {
                        from: BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                            node: BufferedNodeRef::ScheduledFactory {
                                handle: bound,
                                op_index: 0,
                            },
                            index: 0,
                        }),
                        to: BeltEndpointRef::Dangling,
                        belt_length: 64,
                        belt_speed: 1,
                    },
                }],
                operation_metadata: vec![None],
            },
        });
        let tick_outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&tick_outputs);
        assert_eq!(applied.len(), 1, "batch 2 must apply");
        assert!(
            applied[0].operation_failures.is_empty(),
            "cross-batch ref through binding should resolve cleanly, got failures: {:?}",
            applied[0].operation_failures
        );
    }

    /// When a bound server-origin batch fails at apply (the segment
    /// vanished before drain), the target transitions to `Failed` in
    /// the handle index. A later `PendingInScheduled { handle: bound }`
    /// ref against the now-`Failed` target's alias would surface
    /// `UnresolvedHandle` at its own apply time — the "rejected batch 1"
    /// cascade shape, extended across the upper-layer defer. We can't
    /// submit that follow-up batch here (the segment is gone, so
    /// ingress rejects any op targeting it), so this test asserts the
    /// precondition — target is `Failed`, alias is preserved pointing
    /// at it — and relies on the resolver's `get_applied_mappings`
    /// returning `None` for a non-`Applied` target (covered by the
    /// resolver's direct-hit and alias-hit unit behavior).
    #[test]
    fn server_origin_binding_target_transitions_to_failed_on_apply_failure() {
        use factory_types::PowerRole;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 8);

        // Batch 1 bound + scheduled against the real segment.
        let (server_handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                vec![None],
                1,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();

        // Force batch 1 to fail at apply time: drop the target segment
        // from the universe before the drain.
        assert!(
            subsystem.view_mut().universe.remove_segment(segment_id),
            "segment still present"
        );

        let _ = subsystem.force_tick();
        // Batch 1 transitioned to Failed (via the SegmentMissing
        // branch); the alias maps to a target whose mappings are gone,
        // so any later `PendingInScheduled { handle: bound }` ref
        // surfaces `UnresolvedHandle` — the same cascade shape as a
        // direct client→client cross-batch ref against a rejected
        // batch.
        match subsystem.sidecar().handle_index_entry(server_handle) {
            Some(HandleIndexEntry::Failed { .. }) => {}
            other => panic!("expected Failed state for batch 1, got {other:?}"),
        }
        // Alias is preserved — sweep happens only on target GC or
        // explicit cancel, not on apply-failure transition.
        assert!(
            subsystem.sidecar().handle_alias.contains_key(&bound),
            "alias should survive target's Failed transition"
        );
    }

    /// Power-topology sibling: bindings on `schedule_server_power_topology`
    /// install an alias, broadcast with `origin: Server`, and a wire
    /// cancel from the bound client is silently dropped (server-origin
    /// ownership — upper layer only). Power-topology doesn't run the
    /// cross-batch resolver today; this verifies the structural parity
    /// with the segment family.
    #[test]
    fn server_origin_power_topology_binding_install_and_wire_cancel() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 11);

        let (_server_handle, outputs) = subsystem
            .schedule_server_power_topology(
                factory_types::WorldId(0),
                vec![],
                vec![],
                2,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();
        assert!(matches!(
            &outputs[0],
            ServerOutput::BroadcastPowerTopologyScheduled(s) if matches!(s.origin, ScheduledMutationOrigin::Server),
        ));
        assert!(subsystem.sidecar().handle_alias.contains_key(&bound));

        let counter_before = subsystem.unauthorized_cancel_count();
        let cancel_outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle: bound },
        });
        assert!(
            cancel_outputs.is_empty(),
            "wire cancel of a bound handle must be silently dropped, got {cancel_outputs:?}"
        );
        assert_eq!(
            subsystem.unauthorized_cancel_count(),
            counter_before + 1,
            "bound-handle cancel bumps unauthorized counter"
        );
    }

    /// Binding with an unknown `ClientId` is rejected up-front; no side
    /// effects on the handle index, pending queue, or alias map.
    #[test]
    fn binding_unknown_client_rejected() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let unknown = factory_protocol::ClientId(ClientHandle(9999).0);
        let some_handle = factory_protocol::ScheduledMutationHandle::new(1, 1);
        let pending_before = subsystem.pending_mutation_count();
        let index_len_before = subsystem.sidecar().handle_index.len();
        let alias_len_before = subsystem.sidecar().handle_alias.len();

        let err = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![],
                vec![],
                1,
                vec![(unknown, some_handle)],
            )
            .unwrap_err();
        assert_eq!(
            err,
            ScheduleError::BindingUnknownClient { client_id: unknown }
        );
        assert_eq!(subsystem.pending_mutation_count(), pending_before);
        assert_eq!(subsystem.sidecar().handle_index.len(), index_len_before);
        assert_eq!(subsystem.sidecar().handle_alias.len(), alias_len_before);
    }

    /// Binding with a handle whose prefix doesn't match the named client's
    /// assigned prefix is rejected. Covers the prefix-spoofing guard and
    /// the reserved `SERVER_ORIGIN_PREFIX == 0` case (no client has
    /// prefix 0).
    #[test]
    fn binding_prefix_mismatch_rejected() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let expected = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let wrong = factory_protocol::ScheduledMutationHandle::new(expected + 42, 0);

        let err = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![],
                vec![],
                1,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), wrong)],
            )
            .unwrap_err();
        assert_eq!(
            err,
            ScheduleError::BindingPrefixMismatch {
                handle: wrong,
                expected_prefix: expected,
                got_prefix: expected + 42,
            }
        );
    }

    /// Binding a handle that already exists in the per-handle index
    /// (from a live client-origin mutation) is rejected — would shadow
    /// the live entry.
    #[test]
    fn binding_in_use_rejected() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let live = factory_protocol::ScheduledMutationHandle::new(prefix, 3);
        // Live client-origin entry installed via the wire ingress.
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 1,
                handle: Some(live),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        assert!(subsystem.sidecar().handle_index.contains_key(&live));

        let err = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![],
                vec![],
                1,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), live)],
            )
            .unwrap_err();
        assert_eq!(err, ScheduleError::BindingInUse { handle: live });
    }

    /// Wire-cancel of a bound handle from the bound client silently drops
    /// (server-origin ownership gate). The underlying server-origin
    /// mutation still applies at its scheduled tick.
    #[test]
    fn binding_wire_cancel_silent_drop() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 12);
        let (server_handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                5,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();

        let counter_before = subsystem.unauthorized_cancel_count();
        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle: bound },
        });
        assert!(
            outputs.is_empty(),
            "wire cancel of bound handle must be silently dropped"
        );
        assert_eq!(
            subsystem.unauthorized_cancel_count(),
            counter_before + 1,
            "bound-handle cancel bumps unauthorized counter"
        );
        // Target still scheduled — bound client's cancel did nothing.
        assert!(
            subsystem
                .sidecar()
                .handle_index
                .contains_key(&server_handle),
            "server-origin target must remain after bound-handle wire cancel",
        );
        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    /// Bound client disconnect sweeps the alias but leaves the server-
    /// origin target intact — upper layer retains ownership of its
    /// scheduled work.
    #[test]
    fn binding_disconnect_sweeps_alias() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 13);
        let (server_handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                5,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();
        assert!(subsystem.sidecar().handle_alias.contains_key(&bound));

        subsystem.process(ServerInput::ClientDisconnected {
            client: ClientHandle(1),
        });

        assert!(
            !subsystem.sidecar().handle_alias.contains_key(&bound),
            "alias must be swept on bound-client disconnect"
        );
        assert!(
            subsystem
                .sidecar()
                .handle_index
                .contains_key(&server_handle),
            "server-origin target survives bound-client disconnect (upper-layer owns it)",
        );
    }

    /// Client-ingress collision: once an alias is installed for a bound
    /// handle, a later wire-submitted `ClientMutation` naming that same
    /// handle must be rejected with `HandleInUse` — otherwise the
    /// handle would live as both an alias and a client-origin index
    /// entry, giving cross-batch refs two possible lookup targets.
    #[test]
    fn client_mutation_ingress_rejects_handle_already_aliased() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 21);
        subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![],
                vec![],
                3,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 99,
                handle: Some(bound),
                segment_id,
                operations: vec![],
                operation_metadata: vec![],
            },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectMutation { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert!(matches!(
                    rejection.error,
                    MutationErrorKind::HandleInUse { handle } if handle == bound
                ));
            }
            other => panic!("expected RejectMutation, got {other:?}"),
        }
    }

    /// Sibling for the power-topology ingress: client submits a
    /// `PowerTopologyRequest` naming an already-aliased handle → rejected
    /// with `HandleInUse` at the power-topology error enum.
    #[test]
    fn client_power_topology_ingress_rejects_handle_already_aliased() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 22);
        subsystem
            .schedule_server_power_topology(
                factory_types::WorldId(0),
                vec![],
                vec![],
                3,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();

        let outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: PowerTopologyRequest {
                request_id: 77,
                handle: Some(bound),
                world_id: factory_types::WorldId(0),
                ops: vec![],
                op_metadata: vec![],
            },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectPowerTopology { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert!(matches!(
                    rejection.error,
                    PowerTopologyErrorKind::HandleInUse
                ));
            }
            other => panic!("expected RejectPowerTopology, got {other:?}"),
        }
    }

    /// Snapshot export materializes alias indirection: if a pending
    /// batch references a bound handle, the snapshot bundle includes
    /// `(bound_handle, target_mappings)` so a late-join / resync client
    /// rehydrates its bare-map `handle_mappings` with the right key.
    #[test]
    fn snapshot_materializes_alias_backed_referenced_handles() {
        use factory_core::world::mutation::{
            BeltEndpointRef, BufferedNodeRef, ConnectionTarget, PendingEdgeSpec,
        };
        use factory_types::PowerRole;

        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 31);
        subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
                vec![None],
                1,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();
        // Apply batch 1. Server-origin target transitions to `Applied`;
        // alias preserved.
        let _ = subsystem.force_tick();

        // Queue batch 2 referencing the bound handle. Delay up so it
        // stays pending across the snapshot.
        subsystem.set_min_apply_latency(Some(10));
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: MutationRequest {
                request_id: 200,
                handle: None,
                segment_id,
                operations: vec![MutationOp::AddEdge {
                    spec: PendingEdgeSpec {
                        from: BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                            node: BufferedNodeRef::ScheduledFactory {
                                handle: bound,
                                op_index: 0,
                            },
                            index: 0,
                        }),
                        to: BeltEndpointRef::Dangling,
                        belt_length: 64,
                        belt_speed: 1,
                    },
                }],
                operation_metadata: vec![None],
            },
        });

        // New client B triggers a snapshot export that includes the
        // pending batch 2 and its referenced handles.
        let outputs = subsystem.process(ServerInput::AssignClient {
            client: ClientHandle(2),
            worlds: vec![factory_types::WorldId(0)],
        });
        let snapshot_output = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::SendUniverseSnapshot {
                    client,
                    handle_id_mappings,
                    ..
                } if *client == ClientHandle(2) => Some(handle_id_mappings),
                _ => None,
            })
            .expect("snapshot for client 2");
        assert!(
            snapshot_output.iter().any(|(h, _)| *h == bound),
            "snapshot must export mappings under the bound handle so \
             the client's bare-map resolver can find them; got keys {:?}",
            snapshot_output.iter().map(|(h, _)| h).collect::<Vec<_>>()
        );
    }

    /// Cancelling the server-origin target via the in-process cancel path
    /// sweeps any aliases pointing at it — no dead alias left behind.
    #[test]
    fn binding_cancel_target_sweeps_alias() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        subsystem.set_min_apply_latency(Some(5));
        let prefix = subsystem
            .sidecar()
            .client_handle_prefix(ClientHandle(1))
            .expect("registered");
        let bound = factory_protocol::ScheduledMutationHandle::new(prefix, 14);
        let (server_handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                vec![None],
                5,
                vec![(factory_protocol::ClientId(ClientHandle(1).0), bound)],
            )
            .unwrap();
        assert!(subsystem.sidecar().handle_alias.contains_key(&bound));

        subsystem
            .cancel_scheduled(server_handle)
            .expect("cancel of live server-origin handle");

        assert!(
            !subsystem.sidecar().handle_alias.contains_key(&bound),
            "alias pointing at cancelled target must be swept"
        );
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
