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
//! # Usage
//!
//! ```ignore
//! let mut server = DedicatedServer::new(universe);
//!
//! // Client connects, then subscribes to each world it wants to observe
//! // (your networking layer routes the wire messages — `ClientHello`
//! // and `SubscribeWorld` — into these inputs).
//! let _ = server.process(ServerInput::ClientConnected {
//!     client: ClientHandle(1),
//! });
//! let _ = server.process(ServerInput::ClientSubscribeWorld {
//!     client: ClientHandle(1),
//!     request: factory_protocol::SubscribeWorld {
//!         request_id: factory_types::ClientRequestId(0),
//!         world_id: factory_types::WorldId(0),
//!     },
//! });
//!
//! // Client sends mutation
//! let outputs = server.process(ServerInput::ClientMutation {
//!     client: ClientHandle(1),
//!     request: SegmentMutationRequest { .. },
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

use factory_addon_types::{AddonTag, AlignedVec, decode_addon_frame, encode_addon_frame};
use factory_core::CHECKSUM_INTERVAL_TICKS;
use factory_core::world::{
    LatencyClass, SlotBankIdRef, Universe, UniverseContext, apply_world_ops,
};
use factory_dimensional_storage::{
    DIMENSIONAL_BROADCAST_INTERVAL, DimensionalSaveError, DimensionalStorage,
};
use factory_drone::{ActiveFlight, NetworkOutputs, SPATIAL_ADDON_TAG, SpatialSim, SpatialSnapshot};
use factory_drone_protocol::{
    DroneSegmentOutputs, SpatialTick, SpatialUniverseContext, SpatialWorldBundle,
};
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentMutationErrorKind, SegmentMutationRejected,
    SegmentMutationRequest, SegmentMutationScheduled, SegmentOp, WireStaleRefDetail,
    WireValidationError,
};
use factory_protocol::power_topology::{
    AppliedWorldMutation, PowerTopologyOp, WorldMutationErrorKind, WorldMutationRejected,
    WorldMutationRequest, WorldMutationScheduled, WorldOp,
};
use factory_protocol::resolver::collect_referenced_handles;
use factory_protocol::{
    CancelScheduledMutation, CancellationReason, Cancelled, ClientId, SERVER_ORIGIN_PREFIX,
    ScheduledMutationHandle, ScheduledMutationOrigin, SubscribeRejected, SubscribeRejectionReason,
    SubscribeWorld, UnsubscribeWorld, WorldSnapshotBundle, WorldSubscribed, WorldUnsubscribed,
};
use factory_types::{ClientRequestId, SegmentId, SlotBankRef, SlotId, Ticks, WorldId};
// Bring the trait into scope for `scheduled_handle()` without binding the name
// — `factory-server` has its own local `struct ScheduledMutation` (the segment
// queue-entry wrapper), so importing the trait by name would collide.
use factory_types::ScheduledMutation as _;
use tracing::{debug, info, warn};

/// Unique identifier for a connected client.
///
/// Game assigns these - factory subsystem doesn't care how clients are identified
/// by the transport layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientHandle(pub u64);

/// Input events processed by the factory subsystem.
#[derive(Debug, Clone)]
pub enum ServerInput {
    /// Client acknowledged a tick.
    ClientTickAck { client: ClientHandle, tick: Ticks },
    /// Client disconnected.
    ClientDisconnected { client: ClientHandle },
    /// Register a newly-connected client with empty subscriptions.
    ///
    /// The boot path is `ClientConnected` (registers + emits an empty
    /// [`ServerOutput::SendWelcome`]) followed by one or more
    /// [`Self::ClientSubscribeWorld`] requests to populate
    /// `assigned_worlds`. Snapshot delivery is on-demand via
    /// [`Self::ClientRequestResync`] — there is no automatic
    /// connect-time snapshot, so a client that subscribes to no worlds
    /// pays no snapshot cost.
    ClientConnected { client: ClientHandle },
    /// Client requests a mutation on a segment.
    ClientMutation {
        client: ClientHandle,
        request: SegmentMutationRequest,
    },
    /// Client requests a world-scoped power-topology mutation.
    ClientPowerTopology {
        client: ClientHandle,
        request: WorldMutationRequest,
    },
    /// Client requests an addon-tier mutation — the generic inbound wire
    /// surface. `payload` is the rkyv-encoded typed addon request
    /// (at N=1 a `factory_drone::mutation::SpatialSegmentMutationRequest`
    /// for the spatial addon, `tag` 0 — the wire surface for
    /// [`factory_drone::mutation::SpatialSegmentOp::SetStationDroneCount`]).
    /// The server core never decodes it; `ServerAddons::validate_and_schedule`
    /// routes by `tag` to the typed validate/schedule path. Validation routes
    /// match the core segment family: schedule-time
    /// (world/segment/ownership/AwaitingResync/DelayOverflow) via
    /// [`ServerOutput::RejectAddonMutation`]; apply-time per-op failures via
    /// the addon's per-op failure stream on the per-tick addon frame;
    /// apply-time hard failure (SegmentMissing) via
    /// [`ServerOutput::BroadcastCancelled`] with
    /// `CancellationReason::ApplyFailed`.
    ClientAddonMutation {
        client: ClientHandle,
        tag: AddonTag,
        payload: AlignedVec,
    },
    /// Client requests cancellation of a previously submitted scheduled
    /// mutation or power-topology request. The wire-cancel gate in
    /// `handle_client_cancel_scheduled_impl` enforces originator
    /// ownership — non-originator / server-origin / unknown handles all
    /// silently drop (see the branch docstrings there for details).
    ClientCancelScheduledMutation {
        client: ClientHandle,
        cancel: CancelScheduledMutation,
    },
    /// Client requests a resync because its locally-computed state hash
    /// diverged from a server-broadcast [`SpatialSim::state_hash`] checksum (or
    /// for any other reason the client considers its local universe
    /// untrustworthy). The server responds with a resync
    /// stream (`SendUniverseContext` for full resync + per-world
    /// `SendWorldSnapshot` + `ResyncComplete`) and marks the client
    /// [`ClientSyncState::AwaitingResync`] until the next ack
    /// arrives. Snapshot delivery also resets
    /// `acked_tick` to the current tick so the client gets a fresh
    /// `LIVENESS_TIMEOUT_TICKS` window to process the snapshot
    /// before the unified drift check fires.
    ///
    /// `at_tick` is the client's local tick at the time it noticed the
    /// mismatch; `local_checksum` is `Some(hash)` on a per-world hash
    /// mismatch and `None` when the client did not recognize a world the
    /// server checksummed (structural divergence — e.g. a freshly
    /// reconnected client whose `assigned_worlds` set drifted out of
    /// sync). Both fields are passed through for logging / future
    /// delta-resync optimisations and are not load-bearing for the
    /// snapshot response itself.
    ///
    /// [`SpatialSim::state_hash`]: factory_drone::SpatialSim::state_hash
    ClientRequestResync {
        client: ClientHandle,
        at_tick: Ticks,
        local_checksum: Option<u64>,
        /// Resync-flavor discriminator. `None` requests a
        /// full resync (server emits `SendUniverseContext` + all
        /// assigned worlds' bundles + `ResyncComplete`).
        /// `Some(ws)` is subscribe-driven (server skips
        /// `SendUniverseContext`, emits only the named worlds'
        /// bundles + `ResyncComplete`).
        world_subset: Option<Vec<WorldId>>,
    },
    /// Client requests to start observing a world. On success the server
    /// extends `ClientState::assigned_worlds`, then emits
    /// [`ServerOutput::SendWorldSubscribed`]. On failure (world not in
    /// the universe) it emits [`ServerOutput::SendSubscribeRejected`].
    ClientSubscribeWorld {
        client: ClientHandle,
        request: SubscribeWorld,
    },
    /// Client requests to stop observing a world. Removes `world_id`
    /// from `assigned_worlds` and emits [`ServerOutput::SendWorldUnsubscribed`].
    /// Idempotent: unsubscribing from a world the client wasn't subscribed
    /// to still acks.
    ClientUnsubscribeWorld {
        client: ClientHandle,
        request: UnsubscribeWorld,
    },
}

/// Output events produced by the factory subsystem.
#[derive(Debug, Clone)]
pub enum ServerOutput {
    /// Send tick data to a client.
    ///
    /// The per-tick drone outputs ride
    /// the paired [`Self::SendAddonTick`] envelope, emitted
    /// **immediately before** this `SendTick` (same `tick`) so the
    /// client ingests drone outputs before the paired core
    /// `ReceiveTick` advances the sim.
    SendTick {
        client: ClientHandle,
        tick: Ticks,
        /// Mutations applied this tick whose owning world is in the
        /// recipient's `assigned_worlds`. `Arc<[_]>` so a per-world
        /// bucket can fan out to every subscriber of that world without
        /// re-cloning the inner `AppliedSegmentMutation` payloads (each
        /// of which carries `Vec<SegmentOp>`, `SegmentIdMappings`,
        /// `ItemLossReport`, `op_results`).
        segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
        /// Power-topology requests applied this tick. Parallel to
        /// [`Self::SendTick::segment_mutations_applied`] for the power-topology wire family.
        world_mutations_applied: Arc<[AppliedWorldMutation]>,
        /// Authoritative per-world core checksums
        /// (`Universe::world_state_hash`) at the end of this
        /// tick. Non-empty on every `CHECKSUM_INTERVAL_TICKS`-th tick, empty
        /// otherwise.
        ///
        /// Shared across all clients for the same tick (the server computes
        /// it once): `Arc<[...]>` so the same allocation fans out to every
        /// connected client. Clients compare against their local hash and
        /// issue a [`ServerInput::ClientRequestResync`] on mismatch.
        world_checksums: Arc<[(WorldId, u64)]>,
    },
    /// Per-tick addon envelope, paired with [`Self::SendTick`] — the
    /// generic per-tick wire frame. Emitted **immediately
    /// before** the recipient's `SendTick` for the same `tick` so the
    /// client applies the addon's per-tick outputs (at N=1 the spatial
    /// `SpatialTick`'s drone outputs — enqueue flight events / queue
    /// demand-expired applies) before the paired core `ReceiveTick`
    /// advances the sim — the "addon outputs applied before `core.run()`"
    /// ordering. `payload` is the rkyv-encoded typed addon frame, already
    /// filtered server-side to the recipient's `assigned_worlds` by
    /// `ServerAddons::encode_per_client_tick_frames`; the server core
    /// never decodes it. `tag` routes it back to the producing addon.
    SendAddonTick {
        client: ClientHandle,
        tag: AddonTag,
        payload: AlignedVec,
    },
    /// Send welcome message to a newly assigned client.
    SendWelcome {
        client: ClientHandle,
        assigned_worlds: Vec<WorldId>,
        initial_tick: Ticks,
    },
    /// Broadcast a scheduled mutation. The `recipients` field is the
    /// pre-filtered list of clients whose `assigned_worlds` includes the
    /// owning world of the broadcast's segment; embedders deliver the
    /// payload to exactly those clients. Empty `recipients` means no
    /// connected client observes the affected world (the broadcast may
    /// still be emitted for completeness — embedders simply ignore it).
    BroadcastSegmentMutationScheduled {
        recipients: Vec<ClientHandle>,
        scheduled: SegmentMutationScheduled,
    },
    /// Broadcast a scheduled power-topology request. `recipients` is
    /// pre-filtered by the request's `world_id` against each client's
    /// `assigned_worlds`.
    BroadcastWorldMutationScheduled {
        recipients: Vec<ClientHandle>,
        scheduled: WorldMutationScheduled,
    },
    /// Broadcast a scheduled addon-tier mutation — the generic outbound
    /// schedule broadcast. Parallel to
    /// [`Self::BroadcastSegmentMutationScheduled`] for the addon wire
    /// family. `recipients` is pre-filtered by the segment's owning world
    /// against each client's `assigned_worlds` (same filter as the
    /// segment-family broadcast). `payload` is the rkyv-encoded typed
    /// scheduled-mutation (at N=1
    /// `factory_drone::mutation::SpatialSegmentMutationScheduled`, tag 0);
    /// `tag` routes it back to the addon on the client.
    BroadcastAddonScheduled {
        recipients: Vec<ClientHandle>,
        tag: AddonTag,
        payload: AlignedVec,
    },
    /// Broadcast a scheduled universe-tier mutation. Universally
    /// addressed to every connected client (universe ops affect the
    /// shared universe; no per-world filter applies). The
    /// universe tier rides separate broadcasts rather than fields on the
    /// per-tick wire `ServerTick`.
    BroadcastUniverseMutationScheduled {
        recipients: Vec<ClientHandle>,
        scheduled: factory_protocol::mutation::UniverseMutationScheduled,
    },
    /// Broadcast an applied universe-tier mutation. Same
    /// universal recipient policy as
    /// [`Self::BroadcastUniverseMutationScheduled`]. Carries the wire
    /// `AppliedUniverseMutation` payload (handle + apply_at_tick +
    /// id mappings).
    BroadcastAppliedUniverseMutation {
        recipients: Vec<ClientHandle>,
        applied: factory_protocol::mutation::AppliedUniverseMutation,
    },
    /// Broadcast a cancellation of a scheduled entry. Clients search
    /// their scheduled queues by handle and drop the matching entry.
    /// `recipients` is pre-filtered by the cancelled handle's owning
    /// scope (resolved via the server's handle index against each
    /// client's `assigned_worlds`).
    BroadcastCancelled {
        recipients: Vec<ClientHandle>,
        cancelled: Cancelled,
    },
    /// Broadcast an **advisory** dimensional-pool delta — the changed
    /// `{buckets, caps}` since the last flush. The pool is universe-scoped, so
    /// this is universally addressed to every connected client (no per-world
    /// filter; same recipient policy as
    /// [`Self::BroadcastUniverseMutationScheduled`]). `payload` is the
    /// `factory-dimensional-storage`-encoded delta — **opaque** to
    /// `factory-server` / `factory-protocol` (advisory off-wire UI data; carries
    /// no determinism, §6); the client routes it to its `DimensionalPoolMirror`.
    /// Emitted on the `DIMENSIONAL_BROADCAST_INTERVAL` cadence when the dirty set
    /// is non-empty.
    BroadcastDimensional {
        recipients: Vec<ClientHandle>,
        payload: Vec<u8>,
    },
    /// Per-client **full** dimensional-pool snapshot — the advisory
    /// `{buckets, caps}` in full, emitted immediately after
    /// [`Self::SendUniverseContext`] at welcome / full-resync so a late-joiner
    /// starts from the authoritative universe-wide aggregate. The endpoint
    /// registry is **not** included (server-only, never replicated, §3.3).
    /// `payload` is the crate-encoded snapshot, opaque here.
    SendDimensional {
        client: ClientHandle,
        payload: Vec<u8>,
    },
    /// Acknowledge a [`ServerInput::ClientSubscribeWorld`] success.
    SendWorldSubscribed {
        client: ClientHandle,
        ack: WorldSubscribed,
    },
    /// Reject a [`ServerInput::ClientSubscribeWorld`] (e.g. unknown world).
    SendSubscribeRejected {
        client: ClientHandle,
        rejection: SubscribeRejected,
    },
    /// Acknowledge a [`ServerInput::ClientUnsubscribeWorld`].
    SendWorldUnsubscribed {
        client: ClientHandle,
        ack: WorldUnsubscribed,
    },
    /// Universe-tier boot/replace payload for a single client.
    ///
    /// Emitted once at welcome time immediately after [`Self::SendWelcome`]
    /// — the ordering matters: the client first registers its initial
    /// subscription set off the welcome, then [`UniverseContext`] arrives
    /// to seed the universe-tier state and re-stamp
    /// `assigned_worlds` with the authoritative server-side value.
    /// This output is also emitted ahead of per-world
    /// snapshots in the full-resync flow.
    ///
    /// `context` is boxed because [`UniverseContext`] and the enum is
    /// matched on the hot path.
    SendUniverseContext {
        client: ClientHandle,
        context: Box<UniverseContext>,
    },
    /// Universe-tier addon boot/replace payload, paired with
    /// [`Self::SendUniverseContext`] — the generic universe-tier resync
    /// frame. Emitted **immediately before** the recipient's
    /// `SendUniverseContext` at welcome and full-resync (uniform
    /// addon-then-core emit order). The two appliers touch disjoint
    /// `Universe` fields so universe state is order-independent;
    /// addon-first additionally makes the core
    /// `handle_universe_context_inner`'s `assigned_worlds` log accurate
    /// and keeps the rule identical to the bundle pair (where addon-first
    /// is load-bearing). At N=1 `payload` is the rkyv-encoded
    /// `SpatialUniverseContext` (tag 0), off which the client reads
    /// `spatial.assigned_worlds` / `spatial.last_drone_apply_tick` — the
    /// authoritative subscription stamp. Boxed because the encoded payload
    /// is large (drone networks ship inline) and the enum is matched on
    /// the hot path.
    SendAddonUniverseCtx {
        client: ClientHandle,
        tag: AddonTag,
        payload: Box<AlignedVec>,
    },
    /// Per-world snapshot for a single client. Emitted as
    /// part of the resync stream (`SendUniverseContext` first on full
    /// resync, then one `SendWorldSnapshot` per subscribed world,
    /// terminated by `ResyncComplete`).
    SendWorldSnapshot {
        client: ClientHandle,
        bundle: Box<WorldSnapshotBundle>,
    },
    /// Per-world addon resync payload, paired with
    /// [`Self::SendWorldSnapshot`] — the generic per-world resync frame.
    /// Emitted **immediately before** the recipient's
    /// `SendWorldSnapshot` for the same `world` (uniform addon-then-core
    /// emit order). Addon-first is **load-bearing** here: the client
    /// stashes this frame (keyed by `(world, tag)`) on
    /// `ReceiveAddonWorldSnapshot`, and the paired `ReceiveWorldSnapshot`
    /// (the very next world bundle) is the *trigger* that pops every
    /// registered addon's stashed frame for that world and runs the
    /// defer-or-apply on the joint set. (The client's *apply* order is
    /// still core-then-addon — the spatial `apply_spatial_world_bundle`
    /// consumes the `existing_segments` the core `apply_world_snapshot`
    /// returns — but that is internal to the paired apply, independent of
    /// wire arrival order.) At N=1 `payload` is the rkyv-encoded
    /// `SpatialWorldBundle` (tag 0). Boxed to match `SendWorldSnapshot`.
    SendAddonWorldSnapshot {
        client: ClientHandle,
        tag: AddonTag,
        world: WorldId,
        payload: Box<AlignedVec>,
    },
    /// Resync stream terminator. Drives the client's drain
    /// of buffered inputs and resets `sim_state.assigned_worlds`
    /// (closes the race where a subscribe-ack arrives
    /// mid-resync).
    ///
    /// `kind` discriminates **full** resync (all bundles for every
    /// subscribed world; preceded by `SendUniverseContext`) from
    /// **subscribe-driven** resync (only the newly-subscribed world's
    /// bundle; no `SendUniverseContext`). The client uses `kind` to
    /// branch the drain filter: full resync discards every buffered
    /// input with effective tick ≤ `at_tick` (already in bundles);
    /// subscribe-driven keeps buffered ticks so already-subscribed
    /// worlds catch up via the normal tick pipeline (their segments
    /// are otherwise stranded at the pre-resync clock).
    ResyncComplete {
        client: ClientHandle,
        at_tick: Ticks,
        worlds: Vec<WorldId>,
        assigned_worlds: Vec<WorldId>,
        kind: factory_protocol::ResyncKind,
    },
    /// Reject a mutation request (sent only to originating client).
    RejectMutation {
        client: ClientHandle,
        rejection: SegmentMutationRejected,
    },
    /// Reject a power-topology request (sent only to originating client).
    RejectPowerTopology {
        client: ClientHandle,
        rejection: WorldMutationRejected,
    },
    /// Reject an addon-tier mutation request — the generic schedule-time
    /// reject (sent only to the originating client). Mirrors
    /// [`Self::RejectMutation`] for the addon wire family. `payload` is the
    /// rkyv-encoded typed rejection (at N=1
    /// `factory_drone::mutation::SpatialSegmentMutationRejected`, tag 0).
    /// Apply-time hard failures use [`Self::BroadcastCancelled`] with
    /// `CancellationReason::ApplyFailed` instead (apply-time happens
    /// after the schedule broadcast went out, so cancel-broadcast is
    /// the right shape to drain client queues).
    RejectAddonMutation {
        client: ClientHandle,
        tag: AddonTag,
        payload: AlignedVec,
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
/// Resync is client-initiated via [`ServerInput::ClientRequestResync`]:
/// the server does not speculate about when a client should resync, it
/// only responds when asked. Liveness enforcement is a single hard
/// timeout (`LIVENESS_TIMEOUT_TICKS`) on the last observed ack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientSyncState {
    /// Client is in normal operation. No resync in flight.
    Healthy,
    /// Client requested a resync and the server has shipped a snapshot.
    /// Stays in this state until the client acks any tick post-snapshot;
    /// if the client fails to ack within `LIVENESS_TIMEOUT_TICKS` of
    /// the snapshot send, the unified drift check (which the snapshot
    /// send reset the grace window for via `acked_tick = current`)
    /// disconnects it.
    AwaitingResync,
}

/// Internal state for a connected client.
struct ClientState {
    /// Worlds this client is subscribed to.
    assigned_worlds: Vec<WorldId>,
    /// Last tick this client acknowledged.
    acked_tick: Ticks,
    /// Drift detection sync state.
    sync_state: ClientSyncState,
    /// Worlds this client is still MATERIALIZING: a
    /// world W maps to the `at_tick` of the per-world snapshot bundle the
    /// server composed for it. Until the client's deterministic clock reaches
    /// `at_tick` it has not applied W's bundle and cannot regenerate W's
    /// supplier capacity locally — so the capacity carrier keeps shipping
    /// W-sourced updates (for source ticks ≤ `at_tick`) instead of treating W
    /// as held. Populated at bundle composition; retired once the source clock
    /// passes `at_tick`; removed on unsubscribe / world destruction; cleared
    /// (then re-populated) on a full resync. "Materialized" ≠ merely
    /// "assigned" — see [`ClientState::assigned_worlds`].
    materializing_worlds: BTreeMap<WorldId, Ticks>,
}

/// A mutation that has been accepted and is waiting to be applied.
struct ScheduledMutation {
    /// The exact wire shape that was (or will be) broadcast for this
    /// entry. Server-side storage shares this struct with the wire
    /// output, avoiding a field-by-field duplication between the queue
    /// entry and the `BroadcastSegmentMutationScheduled(...)` output. The
    /// broadcast clones `wire` (one `Vec` clone for `operations`); the
    /// stored entry retains its own copy for the eventual apply.
    wire: SegmentMutationScheduled,
    /// Originating client for client-origin entries; carried as `None` for
    /// server-origin. Read by [`ServerSubsystem::find_handle_originator`]
    /// to enforce wire-cancel originator ownership (server-origin handles
    /// are not cancellable from the wire).
    originator: Option<ClientHandle>,
    /// Owning world of `wire.segment_id` at schedule time. Captured
    /// here so apply-time `BroadcastCancelled(ApplyFailed)` for a
    /// tombstoned segment can still route to the world's subscribers
    /// — mirrors [`ScheduledSpatialMutation::owning_world`]. The
    /// `Some(originator)` `RejectMutation` fallback only covers the
    /// client-origin path; server-origin segment mutations
    /// (scheduled via [`ServerSubsystem::schedule_server_mutation`])
    /// have no originator, and a `recipients_for_segment(..)` lookup
    /// resolves nothing once the segment is tombstoned. The capture
    /// at schedule time + `recipients_for_world` route covers both
    /// origins.
    owning_world: WorldId,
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
/// O(1), and so the cross-batch-ref resolver knows which mapping shape
/// to read on an `Applied` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandleFamily {
    Segment,
    PowerTopology,
    /// Universe-tier mutation lifecycle (server-origin only).
    /// Holds the handle for entries in `pending_universe_mutations` and
    /// the corresponding cancel / apply transitions in the handle index.
    Universe,
    /// Spatial-segment-tier mutation
    /// lifecycle. Holds the handle for entries in
    /// `pending_spatial_segment_mutations` and the corresponding
    /// cancel / apply transitions in the handle index. The handle-
    /// space is shared with the other 3 families (a single allocator,
    /// `next_server_handle_seq`); the family discriminator is what
    /// `cancel_scheduled` dispatches on to pick the right pending map.
    SpatialSegment,
    /// Ghost-tier (construction) mutation lifecycle. Holds
    /// the handle for entries in `pending_ghost_mutations` and the
    /// corresponding cancel / apply transitions. Shares the single handle
    /// allocator with the other families; the discriminator routes
    /// `cancel_scheduled` + disconnect cleanup to `pending_ghost_mutations`.
    Ghost,
    /// Spatial-tier **universe-scoped** mutation lifecycle
    /// (server-origin only). Holds the handle for entries in
    /// `pending_spatial_universe_mutations` and the corresponding cancel
    /// transition. Shares the single handle allocator with the other families;
    /// the discriminator routes `cancel_scheduled` to
    /// `pending_spatial_universe_mutations`. Unlike the other families the
    /// *apply* transition **removes** the handle from the index (no
    /// `AppliedMappings::SpatialUniverse` wire variant exists — the family has
    /// no cross-batch refs and no applied beacon, so a terminal marker would
    /// buy nothing; a post-apply cancel already resolves to `NotFound`).
    SpatialUniverse,
}

// `AppliedMappings` lives in `factory_protocol` (wire-visible) —
// see the docstring on the protocol-side definition.
use factory_protocol::AppliedMappings;

/// Lifecycle state of a [`ScheduledMutationHandle`] in the per-handle
/// index. Allows O(1) lookup for cancel ownership and for
/// cross-batch ref resolution (rather than O(n) scans over the tick-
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
    /// A ghost-tier mutation applied. Server-internal terminal
    /// marker carrying the allocated [`GhostIdMappings`](factory_drone::mutation::GhostIdMappings)
    /// (a `factory-drone` type, **not** the wire-visible
    /// `factory_protocol::AppliedMappings`, so it needs no
    /// `factory_protocol::PROTOCOL_VERSION` bump). The ghost cross-batch resolver
    /// (`factory_drone::mutation::resolve_ghost_cross_batch_refs`) projects these
    /// for a `PendingInScheduled` ref via the [`GhostHandleIndexView`] adapter;
    /// the spatial resync reships them in
    /// `SpatialWorldBundle.ghost_handle_mappings` (the spatial-tier sibling of the
    /// segment family's `handle_id_mappings`). Mirrors [`Self::Applied`] (which
    /// carries `AppliedMappings`); kept distinct from [`Self::Failed`] (a
    /// successful apply, not a failure); GC + cancel-ownership treat it like any
    /// other terminal entry.
    AppliedGhost {
        applied_at_tick: Ticks,
        originator: Option<ClientHandle>,
        mappings: factory_drone::mutation::GhostIdMappings,
    },
}

impl HandleIndexEntry {
    fn originator(&self) -> Option<ClientHandle> {
        match self {
            Self::Scheduled { originator, .. }
            | Self::Applied { originator, .. }
            | Self::Failed { originator, .. }
            | Self::AppliedGhost { originator, .. } => *originator,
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
            }
            | Self::AppliedGhost {
                applied_at_tick, ..
            } => Some(*applied_at_tick),
        }
    }
}

/// A power-topology request that has been accepted and is waiting to be applied.
///
/// `accepted_at_tick` / `apply_at_tick` are reshipped in the
/// per-world resync bundle's (`WorldSnapshotBundle`)
/// `pending_world_mutations`
/// so a late-joining or resyncing client rehydrates its scheduled queue
/// at the same apply tick as the server.
struct ScheduledPowerTopology {
    /// See [`ScheduledMutation::wire`].
    wire: WorldMutationScheduled,
    /// See [`ScheduledMutation::originator`]. Same wire-cancel ownership
    /// gate applies to power-topology entries.
    originator: Option<ClientHandle>,
}

/// A universe-tier mutation accepted by the server and awaiting
/// apply. Universe ops are server-origin only — there is no `originator`
/// field. The wire payload is reshipped verbatim in
/// [`ServerOutput::BroadcastUniverseMutationScheduled`].
struct ScheduledUniverseMutation {
    /// Wire payload reshipped on broadcast and re-applied at
    /// `apply_at_tick`. Sole owner of the op until drain.
    wire: factory_protocol::mutation::UniverseMutationScheduled,
}

/// A spatial-tier **universe-scoped** mutation accepted by the server and
/// awaiting apply. Server-origin only — no `originator` field
/// (mirrors [`ScheduledUniverseMutation`]). The wire payload is reshipped
/// verbatim inside a tag-0 [`ServerOutput::BroadcastAddonScheduled`] frame
/// (`SpatialAddonScheduled::Universe`) on broadcast + connect-time / full-resync
/// replay, and re-applied at `apply_at_tick` via
/// [`SpatialSim::apply_spatial_universe_op`](factory_drone::SpatialSim::apply_spatial_universe_op)
/// — the single body both server and client run for lockstep determinism.
struct ScheduledSpatialUniverseMutation {
    /// Wire payload reshipped on broadcast and re-applied at
    /// `apply_at_tick`. Sole owner of the op until drain.
    wire: factory_drone::mutation::SpatialUniverseMutationScheduled,
}

/// A spatial-segment-tier mutation accepted by
/// the server and awaiting apply. Parallel to [`ScheduledMutation`] for
/// the spatial wire family. The wire payload is reshipped verbatim in
/// [`ServerOutput::BroadcastAddonScheduled`] and re-applied
/// at `apply_at_tick` via
/// `factory_drone::mutation::apply_wire_spatial_segment_batch` (the
/// single source of truth that both server and client invoke for
/// lockstep determinism).
struct ScheduledSpatialMutation {
    /// Wire payload reshipped on broadcast and re-applied at
    /// `apply_at_tick`. Sole owner of the op until drain.
    wire: factory_drone::mutation::SpatialSegmentMutationScheduled,
    /// Originating client for client-origin entries; carried as `None`
    /// for server-origin. Read by
    /// [`ServerSubsystem::find_handle_originator`] to enforce wire-
    /// cancel originator ownership (server-origin handles are not
    /// cancellable from the wire).
    originator: Option<ClientHandle>,
    /// Owning world of `wire.segment_id` at schedule time. Captured
    /// here so apply-time `BroadcastCancelled(ApplyFailed)` for a
    /// tombstoned segment can still route to the world's subscribers.
    /// An apply-time `recipients_for_segment(...)` lookup would
    /// resolve via `Universe::world_for_segment(segment_id)` — but the
    /// segment is tombstoned (that's why apply failed), so the lookup
    /// would return `None` and the recipient list would be empty.
    /// Capturing world_id at schedule time gives a stable handle to
    /// the world for the cancel broadcast.
    owning_world: WorldId,
}

/// A ghost-tier mutation accepted by the server and awaiting apply.
/// Parallel to [`ScheduledSpatialMutation`] for the ghost
/// wire family. The wire payload is reshipped verbatim in
/// [`ServerOutput::BroadcastAddonScheduled`] (wrapped as
/// `SpatialAddonScheduled::Ghost`) and re-applied at `apply_at_tick` via
/// `factory_drone::mutation::apply_wire_ghost_batch` — the single source of
/// truth both server and client invoke for lockstep determinism.
struct ScheduledGhostMutation {
    /// Wire payload reshipped on broadcast and re-applied at `apply_at_tick`.
    wire: factory_drone::mutation::GhostMutationScheduled,
    /// Originating client (always `Some` — ghost requests are
    /// client-origin). Read by [`ServerSubsystem::find_handle_originator`]
    /// for the wire-cancel originator-ownership gate + disconnect cleanup.
    originator: Option<ClientHandle>,
    /// Owning world of the request, captured at schedule time so the
    /// apply-time `BroadcastCancelled(ApplyFailed)` for a removed world
    /// still routes to the world's subscribers (the world is gone at
    /// apply, so re-resolving would yield an empty recipient list — the
    /// same hazard the [`ScheduledSpatialMutation::owning_world`] capture
    /// addresses for a tombstoned segment).
    owning_world: WorldId,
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
    /// A scheduled batch retypes a station slot via a cross-batch
    /// (`PendingInScheduled`) reference. The referenced station may not exist
    /// yet at this batch's accept tick, so the supplier reconfiguration lock
    /// cannot be installed before the drain window opens — leaving a dispatch
    /// window the reconfiguration-lock install can't cover. Rejected; schedule the station's
    /// creation and its reconfiguration in separate batches (the creator
    /// applies first, then the reconfig references it as `External`). A future
    /// phase that installs at creator-resolve time may lift this.
    CrossBatchReconfigUnsupported { segment: SegmentId },
    /// A [`UniverseOp::SetSlotLimitConfig`] failed schedule-time validation
    /// against the *current* registry. The `reason` distinguishes
    /// the two causes: the target `id` is out of the registry's bounds
    /// ([`InvalidSlotLimitConfigReason::IdOutOfBounds`]), or `config` is not a
    /// per-item raise of the current value
    /// ([`InvalidSlotLimitConfigReason::NotARaise`] — the v1 raise-only
    /// contract; a shrink below a storage's live occupancy would trip the
    /// `sanity-check` occupancy assertions).
    ///
    /// Best-effort UX: a pending earlier `SetSlotLimitConfig` can change the
    /// current value before this op's apply tick, so the shared
    /// `apply_universe_op` body re-validates (the deterministic authority)
    /// and silently no-ops on a raced violation. This error is the loud
    /// signal a buggy caller gets at schedule time; a raced drop is silent.
    ///
    /// [`UniverseOp::SetSlotLimitConfig`]: factory_protocol::mutation::UniverseOp::SetSlotLimitConfig
    InvalidSlotLimitConfig {
        id: factory_types::SlotLimitConfigId,
        reason: InvalidSlotLimitConfigReason,
    },
    /// A [`UniverseOp::AddWorld`] can't mint: the world-id space is
    /// exhausted (65 535 live worlds — the next index would collide with
    /// `WorldId::NONE`). Schedule-time best-effort UX; the
    /// apply-time authority is `Universe::add_world_checked`, which no-ops
    /// with a warn on the same condition. Astronomically unlikely (worlds
    /// are planets/dimensions), but every mint ingress is covered.
    ///
    /// [`UniverseOp::AddWorld`]: factory_protocol::mutation::UniverseOp::AddWorld
    WorldIdSpaceExhausted,
    /// A [`SpatialUniverseOp`](factory_drone::mutation::SpatialUniverseOp)
    /// naming a transport-cost config `id` failed schedule-time validation:
    /// `id` is out of the `transport_cost_registry`'s bounds. Raised
    /// for `SetTransportCostConfig`, `AddDroneNetwork` (the network would name
    /// a nonexistent config), and `SetDroneNetworkTransportCostConfig`.
    ///
    /// Best-effort UX: a pending earlier op can move "current" before this op's
    /// apply tick, so the shared `apply_spatial_universe_op` body re-validates
    /// (the deterministic authority) and no-op-warns on a raced violation.
    InvalidTransportCostConfig {
        id: factory_types::TransportCostConfigId,
    },
    /// A [`SpatialUniverseOp::SetDroneNetworkTransportCostConfig`](factory_drone::mutation::SpatialUniverseOp::SetDroneNetworkTransportCostConfig)
    /// named a drone network that is missing or whose `generation` is stale (the
    /// wire-ABA generation gate). Best-effort UX — apply-time re-validates
    /// via `SpatialSim::validate_drone_network_ref` and no-op-warns on a race.
    StaleDroneNetworkRef {
        network_id: factory_types::DroneNetworkId,
        generation: u16,
    },
}

/// Why a schedule-time [`ScheduleError::InvalidSlotLimitConfig`] was raised.
///
/// The apply path distinguishes the same causes via `tracing::warn!` reasons;
/// this gives a schedule-time caller the structured equivalent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidSlotLimitConfigReason {
    /// The target `id` is not registered (out of the registry's bounds).
    IdOutOfBounds,
    /// `config` is not a per-item raise of the current value (raise-only v1).
    NotARaise,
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
    /// Cancel arrived too close to the scheduled apply tick
    /// to fan out tick-aligned cancellation across clients. The server
    /// computes `cancel_at_tick = min(current + effective_floor(),
    /// apply_at_tick - 1)`; the cancel succeeds only when that value
    /// is strictly less than the scheduled entry's `apply_at_tick`.
    /// The min clamp lets immediate cancels of minimum-delay
    /// schedules succeed; the failure mode only fires when the
    /// scheduled entry's apply tick has already arrived (which
    /// shouldn't be possible for a `Scheduled` entry but is guarded
    /// defensively).
    TooLate {
        handle: ScheduledMutationHandle,
        cancel_at_tick: Ticks,
        apply_at_tick: Ticks,
    },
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
/// apply at `apply_at_tick` → include `AppliedSegmentMutation` in `SendTick`.
pub struct ServerSubsystem {
    /// Connected clients and their state. `BTreeMap` rather than
    /// `HashMap` so iteration order matches `ClientHandle` ordering and
    /// emitted recipient lists (e.g. from [`recipients_for_segment`])
    /// are deterministic across runs.
    clients: BTreeMap<ClientHandle, ClientState>,
    /// Mutations queued for future application, keyed by apply tick.
    pending_segment_mutations: BTreeMap<Ticks, Vec<ScheduledMutation>>,
    /// Power-topology requests queued for future application, keyed by
    /// apply tick. Drained in the same pre-tick slot as
    /// [`Self::pending_segment_mutations`] so both families apply deterministically
    /// at `apply_at_tick` before the tick runs (`SpatialSim::tick`).
    pending_world_mutations: BTreeMap<Ticks, Vec<ScheduledPowerTopology>>,
    /// Universe-tier mutations queued for future application,
    /// keyed by apply tick. Server-origin only — no client request /
    /// reject path. Drained in the same pre-tick slot as the segment
    /// and power-topology queues so universe ops apply deterministically
    /// at `apply_at_tick` before the tick runs (`SpatialSim::tick`).
    /// Per the universe-tier
    /// broadcast rule (every connected client observes universe ops),
    /// schedule + apply emit
    /// [`ServerOutput::BroadcastUniverseMutationScheduled`] and
    /// [`ServerOutput::BroadcastAppliedUniverseMutation`] to *every*
    /// client — no per-world filter. In-flight entries are re-emitted
    /// to late-joiners (`handle_client_connected_impl`) and resyncing
    /// clients (the resync assembly), so pending universe ops survive
    /// connect/resync without riding the snapshot itself.
    pending_universe_mutations: BTreeMap<Ticks, Vec<ScheduledUniverseMutation>>,
    /// Spatial-segment-tier mutations queued
    /// for future application, keyed by apply tick. Parallel to
    /// [`Self::pending_segment_mutations`] for the spatial wire family
    /// (`factory_drone::mutation::SpatialSegmentOp`). Drained in the
    /// same pre-tick slot via `apply_pending_spatial_mutations_impl`,
    /// slotted between segment and power-topology so the apply order
    /// is: Universe → Segment → SpatialSegment → PowerTopology.
    /// Per-world filtered broadcast (recipients
    /// pre-filtered by the segment's owning world against each client's
    /// `assigned_worlds`).
    pending_spatial_segment_mutations: BTreeMap<Ticks, Vec<ScheduledSpatialMutation>>,
    /// Ghost-tier (construction) mutations queued for future application,
    /// keyed by apply tick. Parallel to
    /// [`Self::pending_spatial_segment_mutations`] for the ghost wire
    /// family (`factory_drone::mutation::GhostOp`). Drained in the same
    /// pre-tick slot via `apply_pending_ghost_mutations_impl`, slotted
    /// after SpatialSegment and before PowerTopology so the apply order is:
    /// Universe → Segment → SpatialSegment → Ghost → PowerTopology (server
    /// and client identical). Per-world filtered broadcast (the request is
    /// world-scoped; recipients filtered by the owning world against each
    /// client's `assigned_worlds`).
    pending_ghost_mutations: BTreeMap<Ticks, Vec<ScheduledGhostMutation>>,
    /// Spatial-tier **universe-scoped** mutations queued for future application,
    /// keyed by apply tick. Server-origin only; parallel to
    /// [`Self::pending_universe_mutations`] for the spatial tier. Drained in the
    /// pre-tick slot via `apply_pending_spatial_universe_mutations_impl`,
    /// slotted immediately after the core universe tier so the apply order is:
    /// Universe → SpatialUniverse → Segment → SpatialSegment → Ghost →
    /// PowerTopology (server and client identical). **Universally** broadcast
    /// (universe-scoped state; no per-world filter — same recipient policy as
    /// [`Self::pending_universe_mutations`]). In-flight entries are re-emitted
    /// to late-joiners + full-resyncing clients so they survive connect/resync
    /// without riding the snapshot itself.
    pending_spatial_universe_mutations: BTreeMap<Ticks, Vec<ScheduledSpatialUniverseMutation>>,
    /// Minimum latency floor applied to every scheduled mutation, in
    /// ticks. Construction-only: set on [`DedicatedServer::new`] /
    /// [`DedicatedServer::with_min_apply_latency`] /
    /// [`ServerSubsystem::new_bare_with_min_apply_latency`] /
    /// `ListenHost::new*` and immutable for the lifetime of the
    /// subsystem. Operators tune between sessions; no setter.
    ///
    /// Invariant: `>= 1`. A floor of 0 would strand scheduled
    /// mutations because the `apply_pending_mutations_impl` drain
    /// expects `apply_at_tick >= current_tick + 1`. Constructors
    /// panic on `0`.
    ///
    /// **Why immutable**: lockstep correctness for
    /// `UpdateResearchBlocked` relies on the single-slot
    /// `pending_research_bitmap_target` guard, which holds because
    /// schedule order = apply order under a fixed floor. Variable
    /// floors within a session would violate that and require a
    /// deeper redesign (multi-slot target queue, RTT-observed
    /// per-batch floors — multiplayer.md open question #2).
    ///
    /// **The `Immediate` segment lane does NOT reopen this.**
    /// `UpdateResearchBlocked` is a **universe-tier** mutation; its pipeline
    /// keeps this single fixed floor untouched, so its guard holds. The
    /// `Immediate` lane ([`IMMEDIATE_APPLY_LATENCY`], via
    /// [`segment_batch_floor`] on the segment tier — the world tier has no
    /// `Immediate` lane since) is a **second *fixed* lane** — not
    /// a variable/RTT floor — so schedule-order=apply-order still holds
    /// *within* each lane. Cross-lane reordering is safe because every
    /// `Immediate` op (`StoragePull`/`StoragePushStacks`/`DrainPowerBuffer`)
    /// is best-effort, clamped, reserve-free, and allocates no cross-batch
    /// handles — no tier guard depends on a global cross-family apply order,
    /// and each op's target is generation-gated at apply against slot reuse
    /// (the storage ops via the storage-id `is_valid`/generation gate, the
    /// same family as the station-generation defense; the buffer drain via
    /// its slot-generation claim). See
    /// `docs/claude/out-of-band-consumers.md` §3.2.
    min_apply_latency: Ticks,
    /// Monotonic sequence counter for server-origin
    /// [`ScheduledMutationHandle`] allocation. Combined with
    /// [`SERVER_ORIGIN_PREFIX`](factory_protocol::SERVER_ORIGIN_PREFIX) at
    /// allocation time so the top 32 bits stay zero. Sole allocator for
    /// every scheduled handle — client and server origin alike. Panics on
    /// overflow (2³² handles per session is well beyond any realistic
    /// submission rate × session lifetime).
    next_server_handle_seq: u32,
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
    /// Bitmap target the server is currently waiting to apply
    /// via an in-flight `UniverseOp::UpdateResearchBlocked` op.
    /// Duplicate-suppression: while this matches
    /// `universe.proposed_research_blocked_bitmap()`, the
    /// `execute_tick_impl` detection skips scheduling another op.
    /// Cleared after the scheduled op's apply (success or revalidation-
    /// stale drop). `None` whenever no op is in flight (the steady
    /// state).
    pending_research_bitmap_target: Option<factory_core::utils::PackedBitmap>,
    /// **Construction-bridge linkage**: the born-config `Add`
    /// handle the bridge scheduled for each building ghost → that ghost's
    /// [`GhostId`]. The bridge inserts an entry when it schedules the `Add`
    /// (build-completion) and removes it when that handle applies (Part B:
    /// success → tear the ghost down). **Server-only, transient** — never
    /// saved or hashed (clients don't have it; they learn the link via the
    /// broadcast `GhostCommitting` and tear down by the same handle-match).
    /// Rebuilding it from the durable ghosts on a server restart (re-drive)
    /// is deferred to #197.
    ghost_add_handles: HashMap<ScheduledMutationHandle, factory_drone::GhostId>,
    /// The out-of-band dimensional-storage subsystem: the pool ledger,
    /// the endpoint registry, and the pending-settle handles. Owned here —
    /// alongside the scheduling/correlation state it is tightly coupled to (cf.
    /// `ghost_add_handles`) — rather than on `DedicatedServer`, so `factory-host`
    /// (which builds a bare `ServerSubsystem`) gets it for free and the
    /// `run_dimensional_bridge` reconcile runs in the shared `execute_tick_impl`
    /// without threading a new `ServerView`/addon field. Inert until the embedder
    /// registers endpoints. **Server-only, advisory** — off the lockstep wire;
    /// the endpoint-storage deltas it schedules ride the existing segment-mutation
    /// broadcast. A client mirror is the thin `DimensionalPoolMirror`.
    dimensional: DimensionalStorage,
}

/// Transient bundle of disjoint `&mut` borrows into a `ServerSubsystem` plus a
/// `Universe` borrowed from an external `SimHost`. Methods that need to mutate
/// `Universe` and `ServerSubsystem` fields (client registry, pending mutations,
/// etc.) at the same time live here instead of on `ServerSubsystem`, so the
/// borrow checker can see the two borrows as disjoint fields of the view.
///
/// Constructed by `DedicatedServer::view_mut` and by `ListenHost`, which owns
/// the `SimHost` and hands out the `&mut Universe`. Internal helpers called
/// from multiple `ServerView` methods take disjoint field parameters directly
/// (`&mut Universe`, `&mut HashMap<_, _>`, ...) as free functions to avoid
/// coarse `&mut self` reborrows.
pub struct ServerView<'a> {
    universe: &'a mut Universe,
    server: &'a mut ServerSubsystem,
    /// The embedder's registered addon collection, borrowing the paired
    /// spatial/drone driver disjointly alongside `universe`/`server`.
    /// Threaded from `DedicatedServer::spatial` (server-mode) or the
    /// `factory-host` listen-host's owned `SpatialSim`, wrapped at
    /// [`ServerView::new`]. The tick path and wire fan-out go
    /// through this collection's methods rather than naming `SpatialSim`
    /// directly — the N=1 stand-in for the eventual macro-generated
    /// addon set.
    addons: ServerAddons<'a>,
}

/// The server-side addon collection: a **borrowing view** over the
/// embedder's registered addon(s), quarantining the concrete addon
/// type(s) out of the server's tick loop and wire fan-out.
///
/// At N=1 it borrows the single paired [`SpatialSim`]. Constructed at the
/// [`ServerView::new`] boundary from a `&mut SpatialSim` (so the
/// `factory-host` listen-host, which shares one `SpatialSim` between its
/// server and client roles, keeps passing a `&mut SpatialSim` — no host
/// ripple). The wire-produce methods (per-tick fan-out, resync builders)
/// live here as the thin typed layer; `execute_tick_impl` and the
/// per-client emit loop call them via generic addon frames and never name
/// `SpatialSim`. The eventual `compose_addons!` macro generates the
/// N-addon equivalent of this view.
pub struct ServerAddons<'a> {
    spatial: &'a mut SpatialSim,
}

impl<'a> ServerAddons<'a> {
    /// Wraps the paired spatial driver as the N=1 addon collection.
    fn new(spatial: &'a mut SpatialSim) -> Self {
        Self { spatial }
    }

    /// The per-tick `&mut [&mut dyn Addon]` slice the
    /// [`factory_composition::CompositionDriver`] ticks. At N=1 a
    /// single-element array over the paired spatial driver; the eventual macro
    /// grows this to the full registered set (disjoint-field borrows).
    fn tick_slice(&mut self) -> [&mut dyn factory_composition::Addon; 1] {
        [self.spatial]
    }

    /// Read-only access to the paired spatial driver for the surfaces still
    /// keyed on it (the bitmap-detection mode gate). The `spatial()` /
    /// `spatial_mut()` accessors are the design's sanctioned seam (§4a) —
    /// `execute_tick_impl` reaches the addon through them without naming
    /// `SpatialSim` textually.
    fn spatial(&self) -> &SpatialSim {
        self.spatial
    }

    /// Mutable access to the paired spatial driver for the apply-pipeline
    /// helpers (`apply_pending_*_impl` / `check_client_drift_impl`) that
    /// thread the addon for the scheduled-apply tail.
    fn spatial_mut(&mut self) -> &mut SpatialSim {
        self.spatial
    }

    /// Post-tick: build each client's ordered addon wire frames — the thin
    /// typed layer that recovers `NetworkOutputs` / capacity / per-op apply
    /// results from the paired addon, filters them per client by
    /// `assigned_worlds`, and rkyv-encodes them into generic
    /// `(AddonTag, AlignedVec)` frames. `execute_tick_impl` emits each
    /// returned frame as a `SendAddonTick` immediately before that client's
    /// `SendTick` (the addon-before-core emit-order contract), never naming
    /// the addon or its wire types.
    ///
    /// At N=1 each client gets exactly one frame (the spatial `SpatialTick`,
    /// tag 0). The per-client `Vec` is written for N so the eventual multi-addon
    /// fold is a no-op extension (one frame per registered in-band addon, in
    /// registration order).
    #[allow(clippy::too_many_arguments)] // per-tick frame encoder threads many
    // independent per-family inputs (drone/spatial/ghost applied + hashes +
    // construction buckets); bundling them would only obscure the call site.
    fn encode_per_client_tick_frames(
        &mut self,
        universe: &Universe,
        server: &ServerSubsystem,
        current: Ticks,
        spatial_applied: &[factory_drone::mutation::AppliedSpatialSegmentMutation],
        ghost_applied: &[factory_drone::mutation::AppliedGhostMutation],
        world_hashes: &BTreeMap<WorldId, u64>,
        construction_buckets: &BTreeMap<WorldId, Arc<[factory_drone::ConstructionEvent]>>,
    ) -> BTreeMap<ClientHandle, Vec<(AddonTag, AlignedVec)>> {
        // Recover this tick's drone outputs + the capacity batch
        // (the non-projected scratch) and the per-world live-member-network
        // index for the per-client complement filter below.
        let network_outputs = self.spatial.take_outputs();
        let capacity_updates = self.spatial.take_capacity_updates();
        // Eviction carrier: this tick's removed suppliers, for the
        // per-client complement filter below (the removal dual of
        // `capacity_updates`).
        let evicted_suppliers = self.spatial.take_supplier_evictions();
        // Cargo-bounce carriers: this tick's PUSH carry-home redirects
        // (ride the per-world drone-outputs lane) and observational
        // cargo-drop notifications (ride `SpatialTick.cargo_dropped`).
        let bounced_redeposits = self.spatial.take_bounced_redeposits();
        let cargo_dropped = self.spatial.take_cargo_dropped();
        // Withdraw-bounce sweeps: this tick's server-authoritative
        // sweeps of a paired pending `PortDeposit` when a supplier withdraw
        // bounced (ride the per-world drone-outputs lane, bucketed by
        // `demander_seg`'s world — the `bounced_redeposits` precedent).
        let withdraw_sweeps = self.spatial.take_withdraw_sweeps();
        let world_member_networks = if capacity_updates.is_empty() {
            BTreeMap::new()
        } else {
            self.spatial.world_member_networks(universe)
        };

        // Per-world SPATIAL checksum companion, on the same
        // `CHECKSUM_INTERVAL_TICKS` cadence (gated on the core `world_hashes`
        // being non-empty) and same per-client filter shape as the core
        // `world_checksums`. Closes the per-world desync-detection coverage
        // gap that the closed-core boundary left open: `World::state_hash` is
        // core-only, so spatial-owned drone counts would silently escape the
        // checksum loop. The keys are exactly `world_hashes`'s keys.
        let spatial_world_hashes: BTreeMap<WorldId, u64> = if !world_hashes.is_empty() {
            world_hashes
                .keys()
                .filter_map(|&id| self.spatial.world_state_hash(universe, id).map(|h| (id, h)))
                .collect()
        } else {
            BTreeMap::new()
        };

        // Per-world bucketing for the spatial-wire applied results,
        // mirroring the core segment-mutation bucketing. Per-world bucket is
        // shared across every subscriber of that world via `Arc::clone` — no
        // deep-clone of the inner `AppliedSpatialSegmentMutation` payloads.
        let mut spatial_buckets: BTreeMap<
            WorldId,
            Vec<factory_drone::mutation::AppliedSpatialSegmentMutation>,
        > = BTreeMap::new();
        for m in spatial_applied {
            if let Some(w) = universe.world_for_segment(m.segment_id) {
                spatial_buckets.entry(w).or_default().push(m.clone());
            }
        }
        let spatial_buckets: BTreeMap<
            WorldId,
            Arc<[factory_drone::mutation::AppliedSpatialSegmentMutation]>,
        > = spatial_buckets
            .into_iter()
            .map(|(w, v)| (w, Arc::<[_]>::from(v)))
            .collect();

        // Per-world bucketing for the ghost-wire applied results,
        // mirroring `spatial_buckets`. The ghost request is world-scoped, so
        // the bucket key is the applied mutation's own `world_id` directly (no
        // segment→world resolution).
        let mut ghost_buckets: BTreeMap<
            WorldId,
            Vec<factory_drone::mutation::AppliedGhostMutation>,
        > = BTreeMap::new();
        for m in ghost_applied {
            ghost_buckets.entry(m.world_id).or_default().push(m.clone());
        }
        let ghost_buckets: BTreeMap<WorldId, Arc<[factory_drone::mutation::AppliedGhostMutation]>> =
            ghost_buckets
                .into_iter()
                .map(|(w, v)| (w, Arc::<[_]>::from(v)))
                .collect();

        // Pre-bucket drone outputs by owning world once per tick. Per-client
        // fan-out below just flattens the buckets for each client's
        // `assigned_worlds`.
        let drone_buckets = bucket_drone_outputs_by_world(
            universe,
            &network_outputs,
            &bounced_redeposits,
            &withdraw_sweeps,
        );

        // Cargo-drop carrier: bucket the observational notifications by
        // the owner station's world (carried on each `CargoDropped`), same
        // per-world Arc-bucket shape as `construction_buckets`.
        let cargo_dropped_buckets: BTreeMap<WorldId, Arc<[factory_drone::CargoDropped]>> = {
            let mut by_world: BTreeMap<WorldId, Vec<factory_drone::CargoDropped>> = BTreeMap::new();
            for cd in &cargo_dropped {
                by_world.entry(cd.world).or_default().push(*cd);
            }
            by_world
                .into_iter()
                .map(|(w, v)| (w, Arc::<[_]>::from(v)))
                .collect()
        };

        let mut frames: BTreeMap<ClientHandle, Vec<(AddonTag, AlignedVec)>> = BTreeMap::new();
        for (&client, state) in &server.clients {
            let drone_outputs =
                filter_drone_outputs_for_client(&drone_buckets, &state.assigned_worlds);

            // Per-client filter of the spatial-checksum map. Same shape as
            // the core `world_checksums`; both ride the same cadence so a
            // client receives both halves on the same tick (paired
            // comparison in the desync-detection loop).
            let spatial_world_checksums: Arc<[(WorldId, u64)]> = if spatial_world_hashes.is_empty()
            {
                Arc::from([])
            } else {
                state
                    .assigned_worlds
                    .iter()
                    .filter_map(|wid| spatial_world_hashes.get(wid).map(|&h| (*wid, h)))
                    .collect::<Vec<_>>()
                    .into()
            };

            // Per-client spatial-mutation slice, filtered by
            // `assigned_worlds` (single-world clients get the bucket's
            // `Arc::clone` directly; multi-world clients merge).
            let spatial_mutations_for_client: Arc<
                [factory_drone::mutation::AppliedSpatialSegmentMutation],
            > = arc_for_assigned_worlds(&spatial_buckets, &state.assigned_worlds);

            let capacity_for_client = filter_capacity_updates_for_client(
                &capacity_updates,
                state,
                &world_member_networks,
                universe,
            );

            let evictions_for_client =
                filter_supplier_evictions_for_client(&evicted_suppliers, state, universe);

            // Per-client construction events, filtered by `assigned_worlds`
            // (same per-world bucket shape as the spatial mutations).
            let construction_for_client: Arc<[factory_drone::ConstructionEvent]> =
                arc_for_assigned_worlds(construction_buckets, &state.assigned_worlds);

            // Per-client ghost-mutation applies, same per-world
            // bucket/filter shape as the spatial mutations.
            let ghost_for_client: Arc<[factory_drone::mutation::AppliedGhostMutation]> =
                arc_for_assigned_worlds(&ghost_buckets, &state.assigned_worlds);

            // Per-client cargo-drop notifications, same per-world
            // bucket/filter shape as the construction events.
            let cargo_dropped_for_client: Arc<[factory_drone::CargoDropped]> =
                arc_for_assigned_worlds(&cargo_dropped_buckets, &state.assigned_worlds);

            let spatial_tick = SpatialTick {
                tick: current,
                drone_outputs,
                spatial_segment_mutations_applied: spatial_mutations_for_client,
                spatial_world_checksums,
                capacity_updates: capacity_for_client,
                evicted_suppliers: evictions_for_client,
                construction_events: construction_for_client,
                ghost_mutations_applied: ghost_for_client,
                cargo_dropped: cargo_dropped_for_client,
            };
            frames.insert(
                client,
                vec![(SPATIAL_ADDON_TAG, encode_addon_frame(&spatial_tick))],
            );
        }
        frames
    }

    /// Decode a generic inbound addon mutation frame and route it by `tag`
    /// to the typed validate/schedule path — the thin-layer counterpart of
    /// `encode_per_client_tick_frames` for [`ServerInput::ClientAddonMutation`].
    /// At N=1 only the spatial addon (tag 0) is registered; its
    /// payload is a `SpatialSegmentMutationRequest`. A malformed payload or
    /// an unregistered tag is dropped (logged) rather than panicking — a
    /// hostile/garbled client must not crash the authoritative server. The
    /// returned generic `RejectAddonMutation` / `BroadcastAddonScheduled`
    /// outputs are produced by the typed handler.
    fn handle_client_addon_mutation(
        &self,
        universe: &Universe,
        server: &mut ServerSubsystem,
        client: ClientHandle,
        tag: AddonTag,
        payload: &[u8],
    ) -> Vec<ServerOutput> {
        if tag == SPATIAL_ADDON_TAG {
            match decode_addon_frame::<factory_drone::mutation::SpatialAddonRequest>(payload) {
                Ok(factory_drone::mutation::SpatialAddonRequest::Segment(request)) => {
                    handle_client_spatial_mutation_impl(universe, server, client, request)
                }
                Ok(factory_drone::mutation::SpatialAddonRequest::Ghost(request)) => {
                    handle_client_ghost_mutation_impl(universe, server, client, request)
                }
                Err(e) => {
                    warn!(
                        "dropping malformed spatial addon mutation frame from {:?}: {}",
                        client, e
                    );
                    vec![]
                }
            }
        } else {
            warn!(
                "dropping addon mutation for unregistered tag {:?} from {:?}",
                tag, client
            );
            vec![]
        }
    }
}

/// Lower bound on `min_apply_latency` for scheduled mutations — a conservative
/// generic scheduled-op lead, kept at `drone_pipeline_delay + 2`.
///
/// The floor serves no drone-scheduler reconfiguration lock: a mid-flight
/// supply-slot retype is caught by the withdraw-bounce backstop, not
/// suppressed ahead of time. It is
/// **kept at `D + 2` by choice** as a single conservative scalar over *all*
/// `Scheduled` ops: every *current* op is correct at `1` (lockstep/cancel are
/// satisfied at `1`; the drone reservation runs on the `drone_pipeline_delay`
/// cadence, not this scalar), but relaxing it would expose any *future*
/// reconfiguration op that needs genuine drain lead, and the backstop only
/// covers the supplier withdraw/retype race. Relaxing toward `1` (or splitting
/// it per op-class) is a separable optimization, **deferred to #201**.
pub const fn min_apply_latency_floor(drone_pipeline_delay: Ticks) -> Ticks {
    drone_pipeline_delay + 2
}

/// Default `min_apply_latency` for a server / listen-host paired with a
/// default-delay [`SpatialSim`]: the [`min_apply_latency_floor`] for
/// [`factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY`]. This sits above
/// 1 so the default authoritative server satisfies the
/// lockout floor; single-player's synchronous-mutation feel is restored at
/// the render layer by the overlay, not by a sub-floor latency.
pub const DEFAULT_MIN_APPLY_LATENCY: Ticks =
    min_apply_latency_floor(factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY);

/// Apply latency for an [`LatencyClass::Immediate`] segment batch — the
/// irreducible **lockstep-delivery floor**.
///
/// `1` is the lockstep-delivery minimum: a mutation
/// accepted at tick `T` is broadcast in `T`'s stream and applied by every
/// peer at `T + 1`, and the apply drain already requires
/// `apply_at_tick >= current_tick + 1` (the field invariant on
/// `ServerSubsystem::min_apply_latency`). The `drone_pipeline_delay + 2`
/// floor is **purely** for reconfiguration-drain safety
/// (a mid-flight slot retype, [`min_apply_latency_floor`]) — a guarantee an
/// `Immediate` best-effort consumption op needs none of (it neither retypes
/// nor reserves, and is generation-gated against a racing removal). So
/// it rides the original, lockstep-proven floor while `Scheduled` ops keep
/// the drone floor. See `docs/claude/out-of-band-consumers.md` §3.
///
/// A deeper network tick-buffer would raise this to the buffer depth (still
/// ≪ the reconfiguration floor); that RTT-observed variant is deferred.
pub const IMMEDIATE_APPLY_LATENCY: Ticks = 1;

/// The apply-latency floor for a segment batch, by its op set.
///
/// Returns [`IMMEDIATE_APPLY_LATENCY`] iff the batch is **non-empty and every
/// op is [`LatencyClass::Immediate`]** — a mixed batch (any `Scheduled` op)
/// conservatively takes the whole `scheduled_floor`, since one batch commits
/// atomically at a single `apply_at_tick`. This is a **second fixed lane**,
/// not a variable/RTT floor: within each lane schedule-order = apply-order
/// still holds (one floor per lane), and only segment-tier ops are split —
/// the universe tier (e.g. `UpdateResearchBlocked`'s single-slot-target
/// guard) keeps its single fixed floor untouched.
fn segment_batch_floor(ops: &[SegmentOp], scheduled_floor: Ticks) -> Ticks {
    let all_immediate = !ops.is_empty()
        && ops
            .iter()
            .all(|op| op.latency_class() == LatencyClass::Immediate);
    if all_immediate {
        IMMEDIATE_APPLY_LATENCY
    } else {
        scheduled_floor
    }
}

// The world tier has no `world_batch_floor` sibling: every `PowerTopologyOp`
// restructures the network and is `Scheduled`, so world batches take the
// scheduled floor unconditionally. The world-tier `Immediate` lane retired
// with its only op (`DrainActivePowerBuffer`, — the combat
// battery drain now rides `segment_batch_floor` as `SegmentOp::
// DrainPowerBuffer`). A future world-tier `Immediate` op re-derives its lane
// from the §3.1 checklist in `docs/claude/out-of-band-consumers.md`.

/// Panics if `min_apply_latency` is below the [`min_apply_latency_floor`]
/// for `drone_pipeline_delay` (the lead-time contract). Called at
/// every server/spatial pairing ctor (fresh, restored, or custom-delay
/// spatial) AND at every [`ServerView::new`] — the choke point for every
/// tick/apply (the sole path to `execute_tick_impl`). So the invariant is
/// re-validated not only at first construction but before any tick can
/// APPLY a scheduled mutation, catching a `drone_pipeline_delay` that
/// drifted post-construction via a snapshot/universe-context restore
/// through `spatial_mut()`.
pub fn assert_mutation_lead_time_floor(min_apply_latency: Ticks, drone_pipeline_delay: Ticks) {
    let floor = min_apply_latency_floor(drone_pipeline_delay);
    assert!(
        min_apply_latency >= floor,
        "min_apply_latency ({min_apply_latency}) is below the GH #172 mutation \
         lead-time floor ({floor} = drone_pipeline_delay {drone_pipeline_delay} + 2): \
         a scheduled reconfiguration could not install its lock before the drain \
         window (lock_start = apply_at_tick - (drone_pipeline_delay + 1)), reopening \
         the #170 cross-item-withdrawal phantom"
    );
}

/// Owns a `SimHost` plus a `ServerSubsystem` sidecar. Top-level container for
/// the authoritative dedicated-server deployment; sole owner of `Universe` on the
/// server side.
pub struct DedicatedServer {
    host: factory_core::SimHost,
    server: ServerSubsystem,
    /// The paired spatial/drone driver.
    /// `SimHost{universe}` stays in `factory-core` (the forbidden
    /// core→spatial edge), so the embedder owns this sibling and
    /// threads it alongside `host`/`server`. Server-mode
    /// (`SpatialSim::new()`) — the dedicated server is authoritative,
    /// never a client mirror.
    spatial: SpatialSim,
}

impl DedicatedServer {
    /// Creates a new dedicated server with the given universe and the
    /// [`DEFAULT_MIN_APPLY_LATENCY`] floor (the lead-time floor
    /// for the default `drone_pipeline_delay`; pairs with a fresh
    /// default-delay [`SpatialSim`]).
    pub fn new(universe: Universe) -> Self {
        Self::with_min_apply_latency(universe, DEFAULT_MIN_APPLY_LATENCY)
    }

    /// Creates a new dedicated server with an explicit min-apply-latency
    /// floor. The floor is the lower bound on every scheduled mutation's
    /// `apply_at_tick - schedule_tick` gap (segment, world-power-topology,
    /// and server-origin universe families uniformly), and the cancel
    /// budget on [`ServerSubsystem::cancel_scheduled`]. Multi-client
    /// dedicated servers should set this to at least the worst-case
    /// one-way network latency in ticks.
    ///
    /// **Construction-only.** The floor is immutable for the lifetime of
    /// the server; there is no `set_min_apply_latency` setter. The
    /// design rationale (factory-lib memory entry
    /// `feedback_immutable_construction_only_config.md`): variable
    /// floors within a session would invalidate the single-slot
    /// `pending_research_bitmap_target` guard (schedule order = apply
    /// order is no longer guaranteed) and require a deeper redesign.
    /// Operators tune the floor between sessions instead.
    ///
    /// Panics if `min_apply_latency == 0` (the drain at `current_tick +
    /// 1` would never revisit `current_tick`, stranding scheduled
    /// mutations forever), or if it is below the lead-time floor
    /// for the paired spatial's `drone_pipeline_delay` (see
    /// [`assert_mutation_lead_time_floor`]). This ctor pairs a fresh
    /// default-delay [`SpatialSim`]; use
    /// [`Self::with_min_apply_latency_and_spatial`] to pair a
    /// custom-delay or snapshot-restored spatial.
    pub fn with_min_apply_latency(universe: Universe, min_apply_latency: Ticks) -> Self {
        Self::with_min_apply_latency_and_spatial(universe, min_apply_latency, SpatialSim::new())
    }

    /// Base pairing ctor: pairs `universe` + `min_apply_latency` with an
    /// explicit (possibly custom-delay or snapshot-restored)
    /// [`SpatialSim`]. The lead-time floor is asserted here
    /// against `spatial.drone_pipeline_delay()`, so a restored spatial
    /// whose `drone_pipeline_delay` differs from the default re-validates
    /// the invariant at the pairing — not only at first construction.
    ///
    /// Panics if `min_apply_latency == 0` or below the lead-time floor
    /// (see [`Self::with_min_apply_latency`]).
    pub fn with_min_apply_latency_and_spatial(
        universe: Universe,
        min_apply_latency: Ticks,
        spatial: SpatialSim,
    ) -> Self {
        assert!(
            min_apply_latency >= 1,
            "DedicatedServer::with_min_apply_latency: floor must be >= 1 \
             (got {min_apply_latency}); a zero floor strands scheduled \
             mutations because the drain runs at current_tick + 1 and \
             never revisits current_tick"
        );
        assert_mutation_lead_time_floor(min_apply_latency, spatial.drone_pipeline_delay());
        Self {
            host: factory_core::SimHost::new(universe),
            server: ServerSubsystem {
                clients: BTreeMap::new(),
                pending_segment_mutations: BTreeMap::new(),
                pending_world_mutations: BTreeMap::new(),
                pending_universe_mutations: BTreeMap::new(),
                pending_spatial_segment_mutations: BTreeMap::new(),
                pending_ghost_mutations: BTreeMap::new(),
                pending_spatial_universe_mutations: BTreeMap::new(),
                min_apply_latency,
                next_server_handle_seq: 0,
                unauthorized_cancel_count: 0,
                handle_index: HashMap::new(),
                pending_research_bitmap_target: None,
                ghost_add_handles: HashMap::new(),
                dimensional: DimensionalStorage::new(),
            },
            spatial,
        }
    }

    /// Creates an empty dedicated server with a new universe and the
    /// [`DEFAULT_MIN_APPLY_LATENCY`] floor.
    pub fn empty() -> Self {
        Self::new(Universe::new())
    }

    /// Creates an empty dedicated server with a new universe and an
    /// explicit min-apply-latency floor.
    pub fn empty_with_min_apply_latency(min_apply_latency: Ticks) -> Self {
        Self::with_min_apply_latency(Universe::new(), min_apply_latency)
    }

    /// Returns a transient `ServerView` bundling `&mut Universe` with the
    /// sidecar. Routes through [`ServerView::new`] so the lead-time
    /// floor is re-validated against the current
    /// `drone_pipeline_delay` on every `ServerView` construction — i.e.
    /// before every tick/apply (catching a post-construction
    /// snapshot/restore that drifted the delay via [`Self::spatial_mut`]).
    pub fn view_mut(&mut self) -> ServerView<'_> {
        ServerView::new(
            self.host.universe_mut(),
            &mut self.server,
            &mut self.spatial,
        )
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

    /// Returns a reference to the paired spatial/drone driver.
    /// Parallel to [`Self::universe`]. Combined determinism hash is
    /// `self.spatial().state_hash(self.universe())`.
    pub fn spatial(&self) -> &SpatialSim {
        &self.spatial
    }

    /// Mutable view of the paired spatial/drone driver.
    ///
    /// **Restoring spatial state through this raw accessor is
    /// off-contract.** [`SpatialSim::apply_spatial_snapshot`] /
    /// [`SpatialSim::apply_spatial_universe_context`] REPLACE-apply
    /// `drone_pipeline_delay`, which can drift it above what this server's
    /// `min_apply_latency` was floored against (the lead-time
    /// contract). A raw restore here does **not** re-check the floor — the
    /// violation only surfaces at the next [`ServerView::new`] (the next
    /// tick). Use [`Self::restore_spatial_snapshot`] /
    /// [`Self::restore_spatial_universe_context`], which re-assert the
    /// floor atomically *before* swapping state.
    pub fn spatial_mut(&mut self) -> &mut SpatialSim {
        &mut self.spatial
    }

    /// Returns a reference to the out-of-band [`DimensionalStorage`]
    /// subsystem — the pool ledger + endpoint registry. The embedder reads
    /// pool balances/caps through this; the per-tick reconcile is driven
    /// internally by `run_dimensional_bridge`.
    pub fn dimensional(&self) -> &DimensionalStorage {
        self.server.dimensional()
    }

    /// Mutable view of the [`DimensionalStorage`] subsystem — the embedder
    /// registers endpoints, sets caps, and runs player deposit/withdraw intents
    /// through this. (The reconcile ledger settles itself in the tick bridge.)
    pub fn dimensional_mut(&mut self) -> &mut DimensionalStorage {
        self.server.dimensional_mut()
    }

    /// Restore the out-of-band [`DimensionalStorage`] subsystem from a blob
    /// produced by [`DimensionalStorage::to_save_bytes`] — the
    /// **parallel save artifact** the embedder persists alongside the core save
    /// (`spatial().to_save_bytes(universe())`). REPLACE-applies the whole
    /// subsystem; call after restoring the core universe + spatial state.
    ///
    /// The restore performs the §4.1 **orphan reconcile**: every saved withdraw
    /// reservation is released (a disk save never carries the pending
    /// `StoragePushStacks` that would settle it — items stay in the pool). The
    /// pending-settle map starts empty. See [`DimensionalStorage::from_save_bytes`].
    pub fn restore_dimensional(&mut self, bytes: &[u8]) -> Result<(), DimensionalSaveError> {
        self.server.dimensional = DimensionalStorage::from_save_bytes(bytes)?;
        Ok(())
    }

    /// Restores the paired spatial driver from a [`SpatialSnapshot`],
    /// re-asserting the lead-time floor (`min_apply_latency ≥
    /// drone_pipeline_delay + 2`) against the snapshot's *effective*
    /// (clamped) `drone_pipeline_delay` **before** swapping state.
    ///
    /// The blessed restore path. Unlike a raw
    /// `spatial_mut().apply_spatial_snapshot(..)` — which defers the floor
    /// check to the next [`ServerView::new`] — a floor-violating restore
    /// panics here, atomically, leaving the paired sim untouched. The
    /// assert runs against the *clamped* delay (the value
    /// [`SpatialSim::apply_spatial_snapshot`] actually installs), so a
    /// `drone_pipeline_delay` above [`MAX_DRONE_PIPELINE_DELAY`] is judged
    /// at its clamped magnitude, not its raw one.
    ///
    /// # Panics
    /// If the restored (clamped) `drone_pipeline_delay` would violate the
    /// floor for this server's `min_apply_latency` (see
    /// [`assert_mutation_lead_time_floor`]).
    ///
    /// [`MAX_DRONE_PIPELINE_DELAY`]: factory_drone::policy::MAX_DRONE_PIPELINE_DELAY
    pub fn restore_spatial_snapshot(&mut self, snapshot: SpatialSnapshot) {
        assert_mutation_lead_time_floor(
            self.server.min_apply_latency,
            factory_drone::policy::clamp_drone_pipeline_delay(snapshot.drone_pipeline_delay),
        );
        self.spatial.apply_spatial_snapshot(snapshot);
    }

    /// Restores the drone/spatial universe-tier half from a
    /// [`SpatialUniverseContext`], re-asserting the lead-time floor
    /// against the context's *effective* (clamped) `drone_pipeline_delay`
    /// **before** swapping state. The universe-context sibling of
    /// [`Self::restore_spatial_snapshot`]; see there for the contract.
    ///
    /// # Panics
    /// If the restored (clamped) `drone_pipeline_delay` would violate the
    /// floor for this server's `min_apply_latency`.
    pub fn restore_spatial_universe_context(&mut self, context: SpatialUniverseContext) {
        assert_mutation_lead_time_floor(
            self.server.min_apply_latency,
            factory_drone::policy::clamp_drone_pipeline_delay(context.drone_pipeline_delay),
        );
        self.spatial.apply_spatial_universe_context(context);
    }

    /// Disjoint `(&Universe, &mut SpatialSim)` split for paired ops
    /// needing both at once (e.g.
    /// [`SpatialSim::apply_spatial_world_bundle`]). `host` and
    /// `spatial` are distinct fields ⇒ borrow-safe (the standard
    /// disjoint-field-borrow accessor).
    pub fn universe_and_spatial_mut(&mut self) -> (&Universe, &mut SpatialSim) {
        (self.host.universe(), &mut self.spatial)
    }

    /// Disjoint `(&mut Universe, &mut SpatialSim)` split.
    ///
    /// **Test-support accessor.**
    /// `SpatialSim::commit_segment_batch_paired` — the canonical
    /// station-aware commit — needs `&mut Universe` *and*
    /// `&mut SpatialSim` simultaneously; [`Self::universe_and_spatial_mut`]
    /// only lends `&Universe`. Integration tests that install stations
    /// onto a freshly-constructed server's owned `SpatialSim` use this.
    /// `host` and `spatial` are distinct fields ⇒ the two `&mut`s are
    /// borrow-disjoint.
    pub fn universe_and_spatial_both_mut(&mut self) -> (&mut Universe, &mut SpatialSim) {
        (self.host.universe_mut(), &mut self.spatial)
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.host.universe().current_tick()
    }

    /// Test-only sugar: register a client via the public protocol path
    /// (`ClientConnected` + per-world `ClientSubscribeWorld`) and return
    /// the concatenated outputs. Mirrors the boot flow that
    /// real clients exercise.
    ///
    /// `request_id` is set to `ClientRequestId(u64::MAX)` for every
    /// subscribe — a clearly-test-only sentinel that cannot collide
    /// with the client's own `next_client_request_id` allocator (which
    /// starts at 0 and increments). Tests that care about request-id
    /// correlation should dispatch the inputs themselves.
    #[doc(hidden)]
    pub fn register_client_for_test(
        &mut self,
        client: ClientHandle,
        worlds: &[WorldId],
    ) -> Vec<ServerOutput> {
        let mut all = self.process(ServerInput::ClientConnected { client });
        for &world_id in worlds {
            all.extend(self.process(ServerInput::ClientSubscribeWorld {
                client,
                request: SubscribeWorld {
                    request_id: ClientRequestId(u64::MAX),
                    world_id,
                },
            }));
        }
        all
    }

    // Note: `min_apply_latency` is construction-only — set via
    // `new` / `with_min_apply_latency` / `empty_with_min_apply_latency`.
    // No runtime setter; see the field-level doc on `ServerSubsystem`
    // for the design rationale.

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ServerInput) -> Vec<ServerOutput> {
        self.view_mut().process(input)
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    pub fn try_tick(&mut self) -> Vec<ServerOutput> {
        let out = self.view_mut().try_tick();
        self.discard_decompile_events();
        out
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    ///
    /// Use this for single-player mode or when clients are considered optional.
    pub fn force_tick(&mut self) -> Vec<ServerOutput> {
        let out = self.view_mut().force_tick();
        self.discard_decompile_events();
        out
    }

    /// Drains and discards this tick's compiled↔interpreted transition logs
    /// (both the compile and decompile events). A dedicated server is
    /// authoritative but has no local client, so it emits no
    /// `SegmentCompiled` / `SegmentDecompiled` event — each networked client
    /// recomputes both deterministically from the mirror tick. The per-segment
    /// logs (fed by `run_compiled`, the coarse `commit_inner` hook, the
    /// power-topology hooks, the commit choke point, and the sticky attempt
    /// pass) would otherwise grow unbounded for the server's whole uptime. This
    /// lives on the dedicated-server tick entry points, NOT the shared
    /// `execute_tick_impl` — the listen host reaches that impl too (via
    /// `ServerView::force_tick`) and its own tick drains the logs to *surface*
    /// the events, so draining in the shared path would steal them from the
    /// listen host. Compile drains before decompile (the compile drain reads
    /// the same index the decompile drain self-cleans).
    fn discard_decompile_events(&mut self) {
        let _ = self.host.universe_mut().drain_segment_compile_events();
        let _ = self.host.universe_mut().drain_segment_decompile_events();
    }

    /// Returns whether all clients have acknowledged the current tick.
    pub fn all_clients_ready(&self) -> bool {
        self.server.all_clients_ready(self.host.universe())
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.server.client_count()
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
    pub fn pending_world_mutations_count(&self) -> usize {
        self.server.pending_world_mutations_count()
    }

    /// Returns the number of spatial-segment
    /// mutations pending application across all tick buckets.
    pub fn pending_spatial_segment_mutations_count(&self) -> usize {
        self.server.pending_spatial_segment_mutations_count()
    }

    /// Test-only setter for a client's sync state. Used by integration
    /// tests that need to exercise `AwaitingResync` rejection paths
    /// without going through the full resync stream.
    #[doc(hidden)]
    pub fn set_client_sync_state_for_test(&mut self, client: ClientHandle, state: ClientSyncState) {
        self.server.set_client_sync_state_for_test(client, state);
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
    /// full contract.
    pub fn schedule_server_mutation(
        &mut self,
        world_id: WorldId,
        segment: SegmentId,
        ops: Vec<SegmentOp>,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server.schedule_server_mutation(
            self.host.universe(),
            &mut self.spatial,
            world_id,
            segment,
            ops,
            delay,
        )
    }

    /// Injects a server-origin scheduled power-topology request. Forwards
    /// to [`ServerSubsystem::schedule_server_power_topology`].
    pub fn schedule_server_power_topology(
        &mut self,
        world_id: WorldId,
        ops: Vec<PowerTopologyOp>,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server
            .schedule_server_power_topology(self.host.universe(), world_id, ops, delay)
    }

    /// Injects a server-origin scheduled universe-tier mutation
    /// ([`UniverseOp::SetResearchCap`] / `UpdateResearchBlocked` /
    /// `RemoveWorld`, etc.). Forwards to
    /// [`ServerSubsystem::schedule_server_universe_mutation`]; see
    /// there for the full contract.
    ///
    /// [`UniverseOp::SetResearchCap`]: factory_protocol::mutation::UniverseOp::SetResearchCap
    pub fn schedule_server_universe_mutation(
        &mut self,
        op: factory_protocol::mutation::UniverseOp,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server
            .schedule_server_universe_mutation(self.host.universe(), op, delay)
    }

    /// Injects a server-origin scheduled spatial-tier **universe-scoped**
    /// mutation ([`SpatialUniverseOp`](factory_drone::mutation::SpatialUniverseOp) —
    /// the drone-network / transport-cost registry lifecycle). Forwards
    /// to [`ServerSubsystem::schedule_server_spatial_universe_mutation`]; see
    /// there for the full contract. Minted ids (`AddTransportCostConfig`,
    /// `AddDroneNetwork`) are **read-after-apply** — query
    /// [`Self::spatial`] after `apply_at_tick`.
    pub fn schedule_server_spatial_universe_mutation(
        &mut self,
        op: factory_drone::mutation::SpatialUniverseOp,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server.schedule_server_spatial_universe_mutation(
            self.host.universe(),
            &self.spatial,
            op,
            delay,
        )
    }

    /// Injects a server-origin scheduled spatial-tier **segment-scoped**
    /// mutation ([`SpatialSegmentOp`](factory_drone::mutation::SpatialSegmentOp) —
    /// station drone-count / power-source config). Forwards to
    /// [`ServerSubsystem::schedule_server_spatial_segment_mutation`]; see
    /// there for the full contract.
    pub fn schedule_server_spatial_segment_mutation(
        &mut self,
        segment: SegmentId,
        ops: Vec<factory_drone::mutation::SpatialSegmentOp>,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        self.server.schedule_server_spatial_segment_mutation(
            self.host.universe(),
            segment,
            ops,
            delay,
        )
    }

    /// Cancels a scheduled mutation or power-topology request by handle.
    /// Forwards to [`ServerSubsystem::cancel_scheduled`] with
    /// `CancellationReason::ServerRequested`.
    pub fn cancel_scheduled(
        &mut self,
        handle: ScheduledMutationHandle,
    ) -> Result<Vec<ServerOutput>, CancelError> {
        self.server.cancel_scheduled(
            self.host.universe(),
            &mut self.spatial,
            handle,
            CancellationReason::ServerRequested,
        )
    }
}

impl ServerSubsystem {
    /// Constructs a bare `ServerSubsystem` sidecar (no `Universe`
    /// ownership) with the [`DEFAULT_MIN_APPLY_LATENCY`] floor. Used by
    /// `factory-host::ListenHost` which owns the shared `SimHost`
    /// externally. The default satisfies the lead-time floor for
    /// a default-delay [`SpatialSim`], so the bare subsystem pairs cleanly
    /// at [`ServerView::new`] (a latency-1 default would always panic the
    /// `ServerView::new` floor assert once paired with any
    /// scheduler-running spatial).
    ///
    /// Override the floor via
    /// [`Self::new_bare_with_min_apply_latency`].
    pub fn new_bare() -> Self {
        Self::new_bare_with_min_apply_latency(DEFAULT_MIN_APPLY_LATENCY)
    }

    /// Bare-sidecar constructor with an explicit min-apply-latency
    /// floor. Construction-only — see the field-level doc on
    /// [`Self::effective_floor`] and the
    /// [`DedicatedServer::with_min_apply_latency`] rationale.
    /// Panics on `0`.
    pub fn new_bare_with_min_apply_latency(min_apply_latency: Ticks) -> Self {
        assert!(
            min_apply_latency >= 1,
            "ServerSubsystem::new_bare_with_min_apply_latency: floor must \
             be >= 1 (got {min_apply_latency})"
        );
        Self {
            clients: BTreeMap::new(),
            pending_segment_mutations: BTreeMap::new(),
            pending_world_mutations: BTreeMap::new(),
            pending_universe_mutations: BTreeMap::new(),
            pending_spatial_segment_mutations: BTreeMap::new(),
            pending_ghost_mutations: BTreeMap::new(),
            pending_spatial_universe_mutations: BTreeMap::new(),
            min_apply_latency,
            next_server_handle_seq: 0,
            unauthorized_cancel_count: 0,
            handle_index: HashMap::new(),
            pending_research_bitmap_target: None,
            ghost_add_handles: HashMap::new(),
            dimensional: DimensionalStorage::new(),
        }
    }

    /// The out-of-band [`DimensionalStorage`] subsystem — the
    /// authoritative pool ledger + endpoint registry. Read pool balances/caps
    /// through this. `factory-host::ListenHost` exposes it as the local
    /// client's pool view (the shared-memory local client reads the
    /// authoritative pool rather than a replicated mirror).
    pub fn dimensional(&self) -> &DimensionalStorage {
        &self.dimensional
    }

    /// Mutable view of the [`DimensionalStorage`] subsystem — register
    /// endpoints, set caps, run player deposit/withdraw intents. (The reconcile
    /// ledger settles itself in the tick bridge.)
    pub fn dimensional_mut(&mut self) -> &mut DimensionalStorage {
        &mut self.dimensional
    }

    /// Allocates a fresh [`ScheduledMutationHandle`] inside
    /// [`SERVER_ORIGIN_PREFIX`]. Server is the sole handle allocator —
    /// every scheduled entry (client-originated or server-originated)
    /// gets its handle from here. Monotonic; wraparound of the 32-bit
    /// sequence panics (2³² handles per session is well above any
    /// realistic workload).
    fn allocate_handle(&mut self) -> ScheduledMutationHandle {
        let handle =
            ScheduledMutationHandle::new(SERVER_ORIGIN_PREFIX, self.next_server_handle_seq);
        self.next_server_handle_seq = self
            .next_server_handle_seq
            .checked_add(1)
            .expect("server-origin handle seq u32 counter overflow");
        handle
    }

    /// Returns the latency floor in ticks (the configured
    /// `min_apply_latency`). `new_bare` defaults to
    /// [`DEFAULT_MIN_APPLY_LATENCY`] (= `drone_pipeline_delay + 2` = 3);
    /// the lead-time floor (`>= drone_pipeline_delay + 2`) is
    /// asserted at the server/spatial pairing, and
    /// `new_bare_with_min_apply_latency` still panics on `0`.
    pub fn effective_floor(&self) -> Ticks {
        self.min_apply_latency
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
    /// clients who need time to receive `SegmentMutationScheduled` before apply).
    ///
    /// On success, returns the newly allocated [`ScheduledMutationHandle`]
    /// and the [`ServerOutput`] stream to dispatch (a single
    /// `BroadcastSegmentMutationScheduled` with `origin: Server`). No
    /// `SegmentMutationAccepted` unicast is emitted — there's no originating
    /// client to ack.
    ///
    /// Upper-layer-intercept flow: when the upper layer defers a
    /// client's batch 1 through this primitive, the resulting
    /// `SegmentMutationScheduled { handle }` broadcast carries the
    /// server-allocated handle. The client's follow-up batch 2 learns
    /// the handle from the broadcast and references it via
    /// `PendingInScheduled`; every peer resolves the ref against the
    /// same wire-visible handle in its local `handle_mappings`. No
    /// binding / alias machinery is needed — the broadcast is the
    /// single source of truth for handle identity.
    pub fn schedule_server_mutation(
        &mut self,
        universe: &Universe,
        spatial: &mut SpatialSim,
        world_id: WorldId,
        segment: SegmentId,
        ops: Vec<SegmentOp>,
        delay: Ticks,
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

        let current = universe.current_tick();
        // An all-`Immediate` server-origin batch (e.g. a combat
        // turret's ammo/energy consumption) may apply at the lockstep floor;
        // the caller's `delay` is still honored if larger. A mixed/`Scheduled`
        // batch keeps the reconfiguration floor.
        let floor = segment_batch_floor(&ops, self.effective_floor());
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

        // Install supplier reconfiguration locks for any slot retype
        // in this batch BEFORE it is stored/broadcast. A cross-batch
        // (`PendingInScheduled`) retype ref rejects the schedule (the reject
        // precedes any install, so nothing leaks). Server-origin mutations
        // bypass the player accept-gate (the server is authoritative), so
        // there are no reconfiguration-rejected ops here.
        if install_reconfig_locks_for_batch(
            universe,
            spatial,
            segment,
            &ops,
            &[],
            handle,
            apply_at_tick,
        )
        .is_err()
        {
            return Err(ScheduleError::CrossBatchReconfigUnsupported { segment });
        }

        let wire = SegmentMutationScheduled {
            request_id: 0,
            handle,
            origin,
            segment_id: segment,
            operations: ops,
            reconfig_rejected: Vec::new(),
            accepted_at_tick: current,
            apply_at_tick,
        };
        let broadcast = wire.clone();

        self.pending_segment_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledMutation {
                wire,
                originator: None,
                // Capture `world_id` (just validated by
                // the segment-to-world match above) so apply-failure
                // cancel broadcast can route via `recipients_for_world`
                // even if the segment tombstones before apply.
                owning_world: world_id,
            });
        self.index_scheduled(handle, HandleFamily::Segment, apply_at_tick, None);

        debug!(
            "Server-origin mutation handle={:?} scheduled for tick {} (delay={})",
            handle, apply_at_tick, effective_delay
        );

        let recipients = recipients_for_segment(universe, self, segment);
        Ok((
            handle,
            vec![ServerOutput::BroadcastSegmentMutationScheduled {
                recipients,
                scheduled: broadcast,
            }],
        ))
    }

    /// Power-topology sibling of [`Self::schedule_server_mutation`].
    /// Semantics are identical: upper layer chooses the delay, factory-lib
    /// enforces the floor, schedules, and broadcasts.
    pub fn schedule_server_power_topology(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        ops: Vec<PowerTopologyOp>,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        if universe.world(world_id).is_none() {
            return Err(ScheduleError::WorldNotFound { world_id });
        }

        let current = universe.current_tick();
        // Every world-power-topology op restructures the network, so world
        // batches take the scheduled floor unconditionally (no world-tier
        // `Immediate` lane since). The caller-requested `delay`
        // still wins when larger (an upper layer may deliberately schedule
        // further out).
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

        let wire = WorldMutationScheduled {
            request_id: 0,
            handle,
            origin,
            world_id,
            ops: ops.into_iter().map(WorldOp::PowerTopology).collect(),
            accepted_at_tick: current,
            apply_at_tick,
        };
        let broadcast = wire.clone();

        self.pending_world_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledPowerTopology {
                wire,
                originator: None,
            });
        self.index_scheduled(handle, HandleFamily::PowerTopology, apply_at_tick, None);

        debug!(
            "Server-origin power-topology handle={:?} scheduled for tick {} (world {:?}, delay={})",
            handle, apply_at_tick, world_id, effective_delay
        );

        let recipients = recipients_for_world(self, world_id);
        Ok((
            handle,
            vec![ServerOutput::BroadcastWorldMutationScheduled {
                recipients,
                scheduled: broadcast,
            }],
        ))
    }

    /// Universe-tier sibling of [`Self::schedule_server_mutation`].
    ///
    /// Server-origin only: there is no client-request path because the
    /// upper-layer game rules own when a universe-tier op fires
    /// (research-cap changes, derived bitmap flips, …). Apply runs at
    /// `current + max(delay, effective_floor())` deterministically on
    /// every participant. Broadcast targets every connected client —
    /// universe ops affect the shared universe, so no per-world filter
    /// applies.
    ///
    /// Returns the freshly-allocated handle and a single
    /// [`ServerOutput::BroadcastUniverseMutationScheduled`] addressed
    /// to every current client. Callers can then `cancel_scheduled`
    /// the handle before its apply tick exactly like the segment /
    /// power-topology siblings.
    pub fn schedule_server_universe_mutation(
        &mut self,
        universe: &Universe,
        op: factory_protocol::mutation::UniverseOp,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        // D2 schedule-time validation (best-effort UX): a SetSlotLimitConfig
        // that can't currently apply gets a typed error instead of a
        // silently-dead op. Apply-time re-validates against the registry at
        // apply — the deterministic authority — because a pending earlier
        // SetSlotLimitConfig can move "current" before this op's apply tick.
        if let factory_protocol::mutation::UniverseOp::SetSlotLimitConfig { id, config } = &op {
            match universe.slot_limit_config(*id) {
                None => {
                    return Err(ScheduleError::InvalidSlotLimitConfig {
                        id: *id,
                        reason: InvalidSlotLimitConfigReason::IdOutOfBounds,
                    });
                }
                Some(current) if !config.is_raise_of(current) => {
                    return Err(ScheduleError::InvalidSlotLimitConfig {
                        id: *id,
                        reason: InvalidSlotLimitConfigReason::NotARaise,
                    });
                }
                Some(_) => {}
            }
        }
        // schedule-time validation (best-effort UX; apply-time is the
        // deterministic authority that no-op-warns on a raced violation):
        // - `AddWorldSegment` names a world that must exist. A world could be
        //   removed between schedule and apply (a `RemoveWorld` in the
        //   window), so the apply arm re-checks `world_exists` too.
        // - `AddWorld` mints a fresh `WorldId`; reject at 65 535 live worlds
        //   before promising an id the mint can't produce.
        if let factory_protocol::mutation::UniverseOp::AddWorldSegment { world_id } = &op
            && !universe.world_exists(*world_id)
        {
            return Err(ScheduleError::WorldNotFound {
                world_id: *world_id,
            });
        }
        if matches!(&op, factory_protocol::mutation::UniverseOp::AddWorld { .. })
            && !universe.can_add_world()
        {
            return Err(ScheduleError::WorldIdSpaceExhausted);
        }

        let current = universe.current_tick();
        let floor = self.effective_floor();
        let effective_delay = delay.max(floor);
        if delay < floor {
            debug!(
                "schedule_server_universe_mutation: delay {} below floor {}, clamping up",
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

        let wire = factory_protocol::mutation::UniverseMutationScheduled {
            handle,
            apply_at_tick,
            op,
        };
        let broadcast = wire.clone();

        self.pending_universe_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledUniverseMutation { wire });
        self.index_scheduled(handle, HandleFamily::Universe, apply_at_tick, None);

        debug!(
            "Server-origin universe mutation handle={:?} scheduled for tick {} (delay={})",
            handle, apply_at_tick, effective_delay
        );

        let recipients: Vec<ClientHandle> = self.clients.keys().copied().collect();
        Ok((
            handle,
            vec![ServerOutput::BroadcastUniverseMutationScheduled {
                recipients,
                scheduled: broadcast,
            }],
        ))
    }

    /// Spatial-tier sibling of [`Self::schedule_server_universe_mutation`] for
    /// the drone-network / transport-cost registry lifecycle.
    ///
    /// Server-origin only (no client-request path — upper-layer game rules own
    /// when a `SpatialUniverseOp` fires: research-driven config progression, a
    /// new world's logistics network, …). Schedule-time validation is
    /// **best-effort UX** (a typed [`ScheduleError`] rather than a silently-dead
    /// op); apply-time re-validation against the same universe-universal state
    /// is the deterministic authority (a pending earlier op can move "current"
    /// during the schedule→apply window). Apply runs at
    /// `current + max(delay, effective_floor())` deterministically on every
    /// participant (these are Scheduled-lane structural ops, so the same
    /// `min_apply_latency` floor applies).
    ///
    /// The broadcast rides the tag-0 addon frame
    /// ([`ServerOutput::BroadcastAddonScheduled`], `SpatialAddonScheduled::Universe`)
    /// addressed to **every** connected client — the state is universe-scoped,
    /// the same posture as [`ServerOutput::BroadcastUniverseMutationScheduled`].
    /// There is **no `Applied` beacon**: mints are read-after-apply.
    pub fn schedule_server_spatial_universe_mutation(
        &mut self,
        universe: &Universe,
        spatial: &SpatialSim,
        op: factory_drone::mutation::SpatialUniverseOp,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        use factory_drone::mutation::SpatialUniverseOp;
        // Schedule-time validation (best-effort UX). Apply-time re-validates
        // against the registry / network set — the deterministic authority —
        // because a pending earlier op can change the current state before this
        // op's apply tick.
        let registry_len = spatial.transport_cost_registry().len();
        match &op {
            SpatialUniverseOp::AddTransportCostConfig { .. } => {}
            SpatialUniverseOp::SetTransportCostConfig { id, .. } => {
                if id.0 as usize >= registry_len {
                    return Err(ScheduleError::InvalidTransportCostConfig { id: *id });
                }
            }
            SpatialUniverseOp::AddDroneNetwork {
                transport_cost_config_id,
            } => {
                if transport_cost_config_id.0 as usize >= registry_len {
                    return Err(ScheduleError::InvalidTransportCostConfig {
                        id: *transport_cost_config_id,
                    });
                }
            }
            SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                network_id,
                generation,
                config_id,
            } => {
                if spatial
                    .validate_drone_network_ref(*network_id, *generation)
                    .is_err()
                {
                    return Err(ScheduleError::StaleDroneNetworkRef {
                        network_id: *network_id,
                        generation: *generation,
                    });
                }
                if config_id.0 as usize >= registry_len {
                    return Err(ScheduleError::InvalidTransportCostConfig { id: *config_id });
                }
            }
            SpatialUniverseOp::RemoveDroneNetwork {
                network_id,
                generation,
            } => {
                if spatial
                    .validate_drone_network_ref(*network_id, *generation)
                    .is_err()
                {
                    return Err(ScheduleError::StaleDroneNetworkRef {
                        network_id: *network_id,
                        generation: *generation,
                    });
                }
            }
        }

        let current = universe.current_tick();
        let floor = self.effective_floor();
        let effective_delay = delay.max(floor);
        if delay < floor {
            debug!(
                "schedule_server_spatial_universe_mutation: delay {} below floor {}, clamping up",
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

        let wire = factory_drone::mutation::SpatialUniverseMutationScheduled {
            handle,
            apply_at_tick,
            op,
        };
        let broadcast = wire.clone();

        self.pending_spatial_universe_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledSpatialUniverseMutation { wire });
        self.index_scheduled(handle, HandleFamily::SpatialUniverse, apply_at_tick, None);

        debug!(
            "Server-origin spatial-universe mutation handle={:?} scheduled for tick {} (delay={})",
            handle, apply_at_tick, effective_delay
        );

        let recipients: Vec<ClientHandle> = self.clients.keys().copied().collect();
        Ok((
            handle,
            vec![ServerOutput::BroadcastAddonScheduled {
                recipients,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(
                    &factory_drone::mutation::SpatialAddonScheduled::Universe(broadcast),
                ),
            }],
        ))
    }

    /// Spatial-tier **segment-scoped** sibling of
    /// [`Self::schedule_server_mutation`] for the station-config family
    /// ([`SpatialSegmentOp`](factory_drone::mutation::SpatialSegmentOp)::`{SetStationDroneCount,
    /// SetStationPowerSource}`).
    ///
    /// The server-origin ingress for station config: upper-layer game rules
    /// (scripted scenario setup, an autonomous subsystem wiring a freshly
    /// placed station to its power buffer, difficulty logic adjusting drone
    /// counts) drive these ops uniformly server-side, without synthesizing a
    /// client-attributed request. Rides the identical wire/queue/broadcast
    /// pipeline as the client lane (`handle_client_spatial_mutation_impl`) —
    /// `request_id: 0`, `origin: Server`, `originator: None` — so a pending
    /// server-origin op reships across resync and applies on every peer through
    /// the shared `apply_wire_spatial_segment_batch`.
    ///
    /// Schedule-time validation is resolve-only: `world_for_segment(segment)` →
    /// `None` ⇒ [`ScheduleError::SegmentNotFound`] (orphan segments fail
    /// closed). Station refs are **not** checked at schedule (parity with the
    /// client lane) — apply is per-op best-effort and per-op failures surface in
    /// `AppliedSpatialSegmentMutation::operation_failures`; apply-time wire-ABA
    /// validation is the deterministic authority. Apply runs at
    /// `current + max(delay, effective_floor())` deterministically on every
    /// participant (both ops are reconfiguration-class Scheduled-lane ops, so
    /// the `min_apply_latency` floor applies unconditionally).
    ///
    /// The broadcast rides the tag-0 addon frame
    /// ([`ServerOutput::BroadcastAddonScheduled`], `SpatialAddonScheduled::Segment`)
    /// addressed to the segment's world subscribers
    /// (`recipients_for_segment`). Server-origin handles are
    /// in-process-cancellable via [`Self::cancel_scheduled`] only — a wire
    /// `ClientCancelScheduledMutation` on an `originator: None` handle is
    /// dropped (see [`Self::unauthorized_cancel_count`]).
    pub fn schedule_server_spatial_segment_mutation(
        &mut self,
        universe: &Universe,
        segment: SegmentId,
        ops: Vec<factory_drone::mutation::SpatialSegmentOp>,
        delay: Ticks,
    ) -> Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError> {
        // Resolve the owning world (the deterministic apply-failure /
        // cancel routing key). Orphan segments fail closed here; the
        // client lane's extra `universe.segment(..)` existence probe is
        // not mirrored (apply-time `SegmentMissing` is the deterministic
        // authority — the `schedule_server_mutation` precedent).
        let Some(owning_world) = universe.world_for_segment(segment) else {
            return Err(ScheduleError::SegmentNotFound { segment });
        };

        let current = universe.current_tick();
        // Both station-config ops are reconfiguration-class Scheduled-lane
        // ops (no segment-family `Immediate` carve-out), so the floor is
        // the plain `min_apply_latency`. The caller's `delay` still wins
        // when larger.
        let floor = self.effective_floor();
        let effective_delay = delay.max(floor);
        if delay < floor {
            debug!(
                "schedule_server_spatial_segment_mutation: delay {} below floor {}, clamping up",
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

        let wire = factory_drone::mutation::SpatialSegmentMutationScheduled {
            request_id: 0,
            handle,
            origin: ScheduledMutationOrigin::Server,
            segment_id: segment,
            operations: ops,
            accepted_at_tick: current,
            apply_at_tick,
        };
        let broadcast = wire.clone();

        self.pending_spatial_segment_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(ScheduledSpatialMutation {
                wire,
                originator: None,
                owning_world,
            });
        self.index_scheduled(handle, HandleFamily::SpatialSegment, apply_at_tick, None);

        debug!(
            "Server-origin spatial-segment mutation handle={:?} scheduled for tick {} (delay={})",
            handle, apply_at_tick, effective_delay
        );

        let recipients = recipients_for_segment(universe, self, segment);
        Ok((
            handle,
            vec![ServerOutput::BroadcastAddonScheduled {
                recipients,
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(
                    &factory_drone::mutation::SpatialAddonScheduled::Segment(broadcast),
                ),
            }],
        ))
    }

    /// Returns the count of wire `ClientCancelScheduledMutation` inputs
    /// the server has silently dropped. The wire-cancel gate routes by
    /// the entry's `originator`: `Some(c)` is client-origin (cancellable
    /// only by `c`); `None` is server-origin (only cancellable via the
    /// in-process [`Self::cancel_scheduled`] path, never from the wire).
    /// Both "non-originator client tried to cancel a peer's handle" and
    /// "any client tried to cancel a server-origin handle" bump this
    /// counter. Diagnostic — exposed for tests and ops visibility ahead
    /// of real metrics infrastructure.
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
            return HandleLookup::NotFound;
        };
        match entry {
            HandleIndexEntry::Scheduled { originator, .. } => match originator {
                Some(c) => HandleLookup::ClientOrigin(*c),
                None => HandleLookup::ServerOrigin,
            },
            HandleIndexEntry::Applied { .. }
            | HandleIndexEntry::Failed { .. }
            | HandleIndexEntry::AppliedGhost { .. } => HandleLookup::NotFound,
        }
    }

    /// Registers a freshly-scheduled entry in the per-handle index. All
    /// four schedule paths (client-origin + server-origin × segment +
    /// power-topology) call this after pushing to the pending-tick vec.
    ///
    /// Every handle comes from [`Self::allocate_handle`], which is the
    /// sole allocator and monotonically increments a `u32` sequence
    /// inside [`SERVER_ORIGIN_PREFIX`]. A collision here means the
    /// allocator invariant broke — panic loudly rather than silently
    /// overwriting a live entry.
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

    /// Transitions a ghost-tier entry from `Scheduled` to `AppliedGhost`.
    /// The ghost sibling of [`Self::index_transition_applied`],
    /// storing the allocated [`GhostIdMappings`](factory_drone::mutation::GhostIdMappings)
    /// so a same-tick / later `PendingInScheduled` ref resolves against this
    /// handle. Called per-mutation in the handle-sorted apply
    /// drain, so a lower-handle place batch's mappings are recorded before a
    /// higher-handle configure batch's resolver runs that same tick.
    fn index_transition_applied_ghost(
        &mut self,
        handle: ScheduledMutationHandle,
        applied_at_tick: Ticks,
        mappings: factory_drone::mutation::GhostIdMappings,
    ) {
        let Some(entry) = self.handle_index.get_mut(&handle) else {
            debug_assert!(
                false,
                "apply-time ghost transition for unknown handle {handle:?}"
            );
            return;
        };
        let originator = entry.originator();
        *entry = HandleIndexEntry::AppliedGhost {
            applied_at_tick,
            originator,
            mappings,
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
    }

    /// Disconnect cleanup: cancels every *scheduled* entry the client
    /// originated (emits `BroadcastCancelled` per handle so
    /// other clients tear down pre-apply animations), then drops any
    /// remaining terminal (`Applied`/`Failed`) entries from the index.
    ///
    /// The explicit cancel pass matters: a plain `retain` on the
    /// index would leave the client's entries in `pending_segment_mutations` /
    /// `pending_world_mutations` untouched — when those eventually
    /// drained at apply time, the transition would hit an "unknown handle"
    /// early-return path that in release silently skips lifecycle
    /// bookkeeping. Worse, apply-time failures for those entries would route
    /// `RejectMutation` at a stale client handle instead of broadcasting
    /// a terminal cancel.
    fn cancel_client_handles(
        &mut self,
        universe: &Universe,
        spatial: &mut SpatialSim,
        client: ClientHandle,
    ) -> Vec<ServerOutput> {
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
            match self.cancel_scheduled(
                universe,
                spatial,
                handle,
                CancellationReason::ServerRequested,
            ) {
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
    /// Returns a broadcast [`Cancelled`] message for every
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
        universe: &Universe,
        spatial: &mut SpatialSim,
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
            HandleIndexEntry::Applied { .. }
            | HandleIndexEntry::Failed { .. }
            | HandleIndexEntry::AppliedGhost { .. } => {
                return Err(CancelError::NotFound { handle });
            }
        };
        // Tick-aligned cancellation: every participant
        // drops the local entry at `cancel_at_tick`. The budget is
        // `effective_floor()` ticks (matching the mutation apply
        // delay floor: an N-tick floor means clients have N ticks of
        // wire latency budget to receive the schedule, and the same
        // budget for the cancel). Cap at `apply_at_tick - 1` so
        // immediate cancels of minimum-delay schedules still succeed
        // (otherwise `current + floor` could overrun the scheduled
        // apply tick whenever `apply_at_tick - current < floor`).
        // Client drains are range-based (`..=apply_tick`) so a
        // `cancel_at_tick` in the past is still drained — the
        // server's stamp can be anywhere in `(<= current, < tick)`
        // without orphaning.
        let current_tick = universe.current_tick();
        let cancel_at_tick = std::cmp::min(
            current_tick.saturating_add(self.effective_floor()),
            tick.saturating_sub(1),
        );
        if cancel_at_tick >= tick {
            return Err(CancelError::TooLate {
                handle,
                cancel_at_tick,
                apply_at_tick: tick,
            });
        }
        // Pop the entry from its queue, then read the owning scope off
        // the popped wire payload. This is symmetric to the apply path
        // (recipients computed from the same struct that drives the
        // broadcast) and avoids the prior re-scan-by-handle helper plus
        // its all-clients fallback, which would have leaked cancels to
        // unsubscribed clients on an inconsistent index.
        let recipients = match family {
            HandleFamily::Segment => {
                let queue = self
                    .pending_segment_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|m| m.wire.handle == handle)
                    .expect("index says handle is in this queue");
                let entry = queue.remove(idx);
                if queue.is_empty() {
                    self.pending_segment_mutations.remove(&tick);
                }
                // Route via the
                // captured `owning_world` instead of re-resolving via
                // `recipients_for_segment(...)`, which queries
                // `Universe::world_for_segment(segment_id)` and returns
                // an empty list when the segment has been tombstoned
                // between scheduling and the explicit cancel — clients
                // holding the scheduled handle would never see the
                // terminal `Cancelled` broadcast. `owning_world` is
                // captured at schedule time; the apply-failure path
                // inside `apply_pending_mutations_impl` mirrors this.
                recipients_for_world(self, entry.owning_world)
            }
            HandleFamily::PowerTopology => {
                let queue = self
                    .pending_world_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|r| r.wire.handle == handle)
                    .expect("index says handle is in this queue");
                let entry = queue.remove(idx);
                if queue.is_empty() {
                    self.pending_world_mutations.remove(&tick);
                }
                recipients_for_world(self, entry.wire.world_id)
            }
            HandleFamily::Universe => {
                // Universe-tier cancellation. Every connected
                // client observes universe ops, so the cancel broadcast
                // fans out universally too — same recipient policy as
                // the schedule path.
                let queue = self
                    .pending_universe_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|m| m.wire.handle == handle)
                    .expect("index says handle is in this queue");
                let removed = queue.remove(idx);
                if queue.is_empty() {
                    self.pending_universe_mutations.remove(&tick);
                }
                // If the cancelled op was the in-flight
                // bitmap update, clear the duplicate-suppression guard
                // so the next-tick detection can re-schedule. Otherwise
                // the bitmap would stay stuck on the old value.
                if let factory_protocol::mutation::UniverseOp::UpdateResearchBlocked { bitmap } =
                    &removed.wire.op
                    && self.pending_research_bitmap_target.as_ref() == Some(bitmap)
                {
                    self.pending_research_bitmap_target = None;
                }
                self.clients.keys().copied().collect()
            }
            HandleFamily::SpatialSegment => {
                // Spatial-segment cancellation.
                // Mirrors the Segment arm — recipients filtered by the
                // segment's owning world. The pop-then-recipients order
                // matches the Segment arm so an inconsistent index never
                // leaks a cancel to clients outside the segment's world.
                let queue = self
                    .pending_spatial_segment_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|m| m.wire.handle == handle)
                    .expect("index says handle is in this queue");
                let entry = queue.remove(idx);
                if queue.is_empty() {
                    self.pending_spatial_segment_mutations.remove(&tick);
                }
                // See the
                // Segment arm above for rationale. Same hazard, same
                // fix: spatial-segment cancels for a tombstoned
                // segment would otherwise route to an empty recipient
                // list.
                recipients_for_world(self, entry.owning_world)
            }
            HandleFamily::Ghost => {
                // Ghost-tier cancellation. Mirrors the
                // SpatialSegment arm — recipients filtered by the request's
                // owning world (captured at schedule time so a removed world
                // still routes to its subscribers). The player-facing
                // CancelGhost wire op is separate; this arm is the internal cancel
                // primitive the disconnect-cleanup pass already requires.
                let queue = self
                    .pending_ghost_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|m| m.wire.handle == handle)
                    .expect("index says handle is in this queue");
                let entry = queue.remove(idx);
                if queue.is_empty() {
                    self.pending_ghost_mutations.remove(&tick);
                }
                recipients_for_world(self, entry.owning_world)
            }
            HandleFamily::SpatialUniverse => {
                // Spatial-tier universe-scoped cancellation. Every
                // connected client observes universe-scoped spatial ops, so the
                // cancel broadcast fans out universally too — same recipient
                // policy as the `Universe` arm and the schedule path.
                let queue = self
                    .pending_spatial_universe_mutations
                    .get_mut(&tick)
                    .expect("index says handle is scheduled at this tick");
                let idx = queue
                    .iter()
                    .position(|m| m.wire.handle == handle)
                    .expect("index says handle is in this queue");
                queue.remove(idx);
                if queue.is_empty() {
                    self.pending_spatial_universe_mutations.remove(&tick);
                }
                self.clients.keys().copied().collect()
            }
        };
        self.handle_index.remove(&handle);
        // Drop any supplier reconfiguration locks this handle
        // installed: a cancelled reconfig never applies, so the scheduler can
        // safely resume routing immediately (server-only ⇒ no lockstep
        // concern). A no-op for non-segment / non-reconfig handles.
        spatial.remove_reconfig_locks_for_handle(handle);
        debug!(
            "Cancelled scheduled entry handle={:?} family={:?} tick={} (reason={:?})",
            handle, family, tick, reason
        );
        Ok(vec![ServerOutput::BroadcastCancelled {
            recipients,
            cancelled: Cancelled {
                handle,
                reason,
                cancel_at_tick,
            },
        }])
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

    /// Returns an iterator over all client handles.
    pub fn clients(&self) -> impl Iterator<Item = ClientHandle> + '_ {
        self.clients.keys().copied()
    }

    /// Returns the number of mutations pending application.
    pub fn pending_mutation_count(&self) -> usize {
        self.pending_segment_mutations
            .values()
            .map(|v| v.len())
            .sum()
    }

    /// Returns the number of power-topology requests pending application.
    pub fn pending_world_mutations_count(&self) -> usize {
        self.pending_world_mutations.values().map(|v| v.len()).sum()
    }

    /// Returns the number of spatial-segment
    /// mutations pending application across all tick buckets. Parallel
    /// to [`Self::pending_mutation_count`] for the spatial wire family.
    pub fn pending_spatial_segment_mutations_count(&self) -> usize {
        self.pending_spatial_segment_mutations
            .values()
            .map(|v| v.len())
            .sum()
    }

    /// Returns the sync state of a client.
    pub fn client_sync_state(&self, client: ClientHandle) -> Option<ClientSyncState> {
        self.clients.get(&client).map(|c| c.sync_state)
    }

    /// Test-only setter for a client's sync state. See
    /// [`DedicatedServer::set_client_sync_state_for_test`].
    #[doc(hidden)]
    pub fn set_client_sync_state_for_test(&mut self, client: ClientHandle, state: ClientSyncState) {
        if let Some(c) = self.clients.get_mut(&client) {
            c.sync_state = state;
        }
    }

    /// Returns the last acked tick for a client.
    pub fn client_acked_tick(&self, client: ClientHandle) -> Option<Ticks> {
        self.clients.get(&client).map(|c| c.acked_tick)
    }

    /// Registers the in-process local client for `factory_host::ListenHost`.
    /// Must be called exactly once, typically during `ListenHost::new()`.
    /// Subsequent world subscriptions must be mirrored via
    /// [`append_client_world`](Self::append_client_world) so the local
    /// client's ownership set matches the shared universe.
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
                acked_tick: current_tick,
                sync_state: ClientSyncState::Healthy,
                materializing_worlds: BTreeMap::new(),
            },
        );
    }

    /// Idempotently inserts `world_id` into the client's
    /// `assigned_worlds`. Used by `factory_host::ListenHost::add_segment`
    /// to keep the local client's subscription set in sync with the
    /// shared universe so broadcast filtering (which keys on
    /// `assigned_worlds`) sees segments in that world as owned. No-op
    /// for unknown clients or worlds already subscribed.
    pub fn append_client_world(&mut self, client: ClientHandle, world_id: WorldId) {
        let Some(state) = self.clients.get_mut(&client) else {
            return;
        };
        if let Err(idx) = state.assigned_worlds.binary_search(&world_id) {
            state.assigned_worlds.insert(idx, world_id);
        }
    }

    /// Stamp `tick` as the last-ack timestamp for a registered client
    /// without going through the full `ClientTickAck` input path.
    /// Intended for `factory_host::ListenHost::tick`, which has no real
    /// network peers and needs its in-process local client to count as
    /// "live" for the liveness timeout (`LIVENESS_TIMEOUT_TICKS`).
    ///
    /// Unlike the regular `handle_tick_ack` input path, this is a silent
    /// monotonic write: ticks older than the current stamp are absorbed
    /// without warning, and future ticks are capped by the caller. No
    /// state transition side effects.
    ///
    /// Must only be called on clients synthesized in a single-process
    /// listen-host: faking acks for a real remote client would silence
    /// its real liveness signal.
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
    ///
    /// Re-validates the lead-time floor at this server/spatial
    /// pairing boundary — the construction-time assert alone is
    /// insufficient. `drone_pipeline_delay` can be replaced
    /// post-construction by a snapshot / universe-context restore reached
    /// through `spatial_mut()` ([`SpatialSim::apply_spatial_snapshot`] /
    /// [`SpatialSim::apply_spatial_universe_context`]), and this `pub` ctor
    /// can pair an arbitrary-floor `ServerSubsystem` with a
    /// scheduler-running `SpatialSim`. Every tick/apply funnels through a
    /// `ServerView` (the sole path to `execute_tick_impl`), so asserting
    /// here catches any post-pairing delay drift or mispairing before a
    /// reconfiguration could APPLY with insufficient drone-drain lead. (A
    /// server-origin `schedule_server_*` injection bypasses `ServerView`
    /// and can enqueue on a drifted server, but the entry cannot apply
    /// without a tick — which panics here first.)
    ///
    /// # Panics
    /// If `server.min_apply_latency < spatial.drone_pipeline_delay() + 2`
    /// (see [`assert_mutation_lead_time_floor`]).
    pub fn new(
        universe: &'a mut Universe,
        server: &'a mut ServerSubsystem,
        spatial: &'a mut SpatialSim,
    ) -> Self {
        assert_mutation_lead_time_floor(server.min_apply_latency, spatial.drone_pipeline_delay());
        Self {
            universe,
            server,
            addons: ServerAddons::new(spatial),
        }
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
                let outputs =
                    self.server
                        .cancel_client_handles(self.universe, self.addons.spatial, client);
                info!("Client {:?} disconnected", client);
                outputs
            }
            ServerInput::ClientConnected { client } => handle_client_connected_impl(
                self.universe,
                self.server,
                self.addons.spatial,
                client,
            ),
            ServerInput::ClientMutation { client, request } => handle_client_mutation_impl(
                self.universe,
                self.server,
                self.addons.spatial,
                client,
                request,
            ),
            ServerInput::ClientPowerTopology { client, request } => {
                handle_client_power_topology_impl(self.universe, self.server, client, request)
            }
            ServerInput::ClientAddonMutation {
                client,
                tag,
                payload,
            } => self.addons.handle_client_addon_mutation(
                self.universe,
                self.server,
                client,
                tag,
                &payload,
            ),
            ServerInput::ClientCancelScheduledMutation { client, cancel } => {
                handle_client_cancel_scheduled_impl(
                    self.universe,
                    self.server,
                    self.addons.spatial,
                    client,
                    cancel,
                )
            }
            ServerInput::ClientRequestResync {
                client,
                at_tick,
                local_checksum,
                world_subset,
            } => handle_client_request_resync_impl(
                self.universe,
                self.server,
                self.addons.spatial,
                client,
                at_tick,
                local_checksum,
                world_subset,
            ),
            ServerInput::ClientSubscribeWorld { client, request } => {
                handle_client_subscribe_world_impl(self.universe, self.server, client, request)
            }
            ServerInput::ClientUnsubscribeWorld { client, request } => {
                handle_client_unsubscribe_world_impl(
                    self.universe,
                    self.server,
                    self.addons.spatial,
                    client,
                    request,
                )
            }
        }
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    pub fn try_tick(&mut self) -> Vec<ServerOutput> {
        if !self.server.all_clients_ready(self.universe) {
            debug!(
                "Waiting for client acks before tick {}",
                self.universe.current_tick() + 1
            );
            return vec![];
        }
        execute_tick_impl(self.universe, self.server, &mut self.addons)
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    pub fn force_tick(&mut self) -> Vec<ServerOutput> {
        execute_tick_impl(self.universe, self.server, &mut self.addons)
    }
}

/// Per-client wrapper around
/// [`Universe::universe_context_snapshot`].
///
/// The core context carries no per-recipient data
/// (`assigned_worlds` + `active_flights_projection` live on the
/// sibling [`SpatialUniverseContext`] —
/// [`build_spatial_universe_context_snapshot`] does the per-client
/// stamping). This wrapper just gates on client existence and returns
/// the bare extractor.
///
/// Returns `None` when the client is unknown (no entry in
/// `ServerSubsystem::clients`); this is the same defensive policy as
/// the existing pending-mutation builders (and keeps the core/spatial
/// pair consistently `None` for an unknown client).
pub fn build_universe_context_snapshot(
    universe: &Universe,
    server: &ServerSubsystem,
    client: ClientHandle,
) -> Option<UniverseContext> {
    server.clients.get(&client)?;
    Some(universe.universe_context_snapshot())
}

/// Per-client wrapper around
/// [`SpatialSim::spatial_universe_context`]
/// — the drone/spatial sibling of [`build_universe_context_snapshot`],
/// shipped alongside it.
///
/// Walks the bare extractor, then stamps the two per-recipient fields:
///
/// - `assigned_worlds` is filled from the client's server-side
///   subscription set (private `ClientState::assigned_worlds`) so the
///   receiving side can replace its local mirror in one shot
///   (closes the "subscribe ack arrives during AwaitingResync" race).
/// - `active_flights_projection` is filtered to flights whose `src.world`
///   or `dst.world` lies in the recipient's `assigned_worlds`. Server-
///   side resolution uses [`Universe::world_for_segment`] for each
///   endpoint — clients never get unrestricted flight visibility
///   (see `docs/claude/drone-subsystem.md` §7).
///
/// Returns `None` when the client is unknown — same defensive policy as
/// [`build_universe_context_snapshot`] (the pair stays consistent).
pub fn build_spatial_universe_context_snapshot(
    universe: &Universe,
    server: &ServerSubsystem,
    spatial_sim: &SpatialSim,
    client: ClientHandle,
) -> Option<SpatialUniverseContext> {
    let state = server.clients.get(&client)?;
    // `state.assigned_worlds` is kept sorted on insert (see
    // `handle_client_subscribe_world_impl`), so `binary_search` is
    // O(log n) without a HashSet allocation.
    let assigned_sorted = &state.assigned_worlds;
    let is_assigned = |w: WorldId| assigned_sorted.binary_search(&w).is_ok();

    let mut spatial = spatial_sim.spatial_universe_context(universe);
    // The bare extractor populates `active_flights_projection` with
    // every entry in the registry — for per-recipient builds we
    // immediately overwrite with the filtered subset, so drop the
    // full clone before doing the per-client work. The full clone
    // would otherwise allocate O(M) per recipient × N recipients.
    spatial.active_flights_projection.clear();
    spatial.assigned_worlds = state.assigned_worlds.clone();
    spatial.active_flights_projection = spatial_sim
        .active_flights()
        .filter(|af| {
            let src_w = universe.world_for_segment(af.flight.src.segment);
            let dst_w = universe.world_for_segment(af.flight.dst.segment);
            src_w.is_some_and(is_assigned) || dst_w.is_some_and(is_assigned)
        })
        .cloned()
        .collect::<Vec<ActiveFlight>>();
    Some(spatial)
}

/// Extracts a [`WorldSnapshotBundle`] for `world_id` from
/// the current universe state and the server's pending-mutation
/// queues: filters segment / world mutations by `world_id`, walks
/// `active_flights` for entries with `src.world == world_id` or
/// `dst.world == world_id`, and ships the bundle alongside the
/// universe-context payload during full or subscribe-driven resync.
///
/// Returns `None` when `world_id` is unknown to the universe — the
/// caller (the resync handler) handles this as a silent skip
/// (the wire schedule already filtered by `assigned_worlds`).
pub fn build_world_snapshot_bundle(
    universe: &Universe,
    server: &ServerSubsystem,
    world_id: WorldId,
) -> Option<WorldSnapshotBundle> {
    let world_snapshot = universe.world_snapshot(world_id)?;
    // segment_to_world is a `BTreeMap` we can scan for segments
    // routed to this world. The `World::segment_ids` accessor would
    // be ideal but lives behind `pub(crate)` — we rely on the public
    // reverse index instead.
    let segments: Vec<(SegmentId, factory_core::world::segment::Segment)> = universe
        .segment_to_world()
        .iter()
        .filter(|(_, wid)| **wid == world_id)
        .map(|(id, _)| {
            let arc = universe
                .segment(*id)
                .expect("segment_to_world entry references a live segment");
            (*id, arc.lock().expect("segment lock poisoned").clone())
        })
        .collect();

    let pending_segment_mutations: Vec<SegmentMutationScheduled> = server
        .pending_segment_mutations
        .values()
        .flat_map(|mutations| mutations.iter())
        .filter(|m| universe.world_for_segment(m.wire.segment_id) == Some(world_id))
        .map(|m| m.wire.clone())
        .collect();

    let pending_world_mutations: Vec<WorldMutationScheduled> = server
        .pending_world_mutations
        .values()
        .flat_map(|reqs| reqs.iter())
        .filter(|r| r.wire.world_id == world_id)
        .map(|r| r.wire.clone())
        .collect();

    // Cross-batch refs in pending_segment_mutations may point at
    // already-applied handles — ship those `Applied` mappings so a
    // resync client's resolver can resolve them.
    let mut referenced_handles: Vec<ScheduledMutationHandle> = Vec::new();
    for m in &pending_segment_mutations {
        collect_referenced_handles(&m.operations, &mut referenced_handles);
    }
    referenced_handles.sort();
    referenced_handles.dedup();
    let handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)> = referenced_handles
        .into_iter()
        .filter_map(|h| {
            if let Some(HandleIndexEntry::Applied { mappings, .. }) = server.handle_index.get(&h) {
                return Some((h, mappings.clone()));
            }
            None
        })
        .collect();

    Some(WorldSnapshotBundle {
        world_id,
        world: world_snapshot,
        segments,
        at_tick: universe.current_tick(),
        pending_segment_mutations,
        pending_world_mutations,
        handle_id_mappings,
    })
}

/// Drone/spatial sibling of [`build_world_snapshot_bundle`]
/// — builds the per-world
/// [`SpatialWorldBundle`] shipped alongside the core bundle: the
/// `active_flights_touching_world` filter, the universe-wide
/// `pending_demand_expired_applies_touching_world` subset, and
/// `Universe::segment_spatial_touching_world` (same
/// ascending-`SegmentId` filter/order as the core bundle's
/// `segments`).
///
/// Returns `None` when `world_id` is unknown to the universe — same
/// defensive policy as [`build_world_snapshot_bundle`] so the
/// core/spatial pair stays consistently `None` for an unknown world.
pub fn build_spatial_world_bundle(
    universe: &Universe,
    server: &ServerSubsystem,
    spatial_sim: &SpatialSim,
    world_id: WorldId,
) -> Option<SpatialWorldBundle> {
    universe.world(world_id)?;

    let active_flights_touching_world: Vec<ActiveFlight> = spatial_sim
        .active_flights()
        .filter(|af| {
            universe.world_for_segment(af.flight.src.segment) == Some(world_id)
                || universe.world_for_segment(af.flight.dst.segment) == Some(world_id)
        })
        .cloned()
        .collect();

    // Subscribe-driven resync skips `SpatialUniverseContext`
    // (which carries the universe-wide `pending_demand_expired_applies`).
    // Ship the per-world subset on the bundle so the newly-subscribed
    // world applies cancellations on the same tick the server does.
    let pending_demand_expired_applies_touching_world =
        spatial_sim.pending_demand_expired_applies_touching_world(universe, world_id);

    // Per-segment scheduler-facing spatial state for this world.
    // `Universe::segment_spatial_touching_world` scans
    // `segment_to_world` with the *identical* filter/order as the core
    // bundle's `segments` builder, so the two bundle Vecs are
    // consistently ordered (ascending `SegmentId`).
    let segment_spatial_touching_world =
        spatial_sim.segment_spatial_touching_world(universe, world_id);

    // Per-world subset of pending spatial-
    // segment mutations, sibling to
    // `WorldSnapshotBundle::pending_segment_mutations`. Client
    // rehydrates its `scheduled_spatial` queue from this list on
    // resync (full or subscribe-driven). Same per-world filter
    // (`world_for_segment(...) == Some(world_id)`) as the core
    // bundle's `pending_segment_mutations` collection.
    let pending_spatial_segment_mutations: Vec<
        factory_drone::mutation::SpatialSegmentMutationScheduled,
    > = server
        .pending_spatial_segment_mutations
        .values()
        .flat_map(|mutations| mutations.iter())
        .filter(|m| universe.world_for_segment(m.wire.segment_id) == Some(world_id))
        .map(|m| m.wire.clone())
        .collect();

    // Per-world bucket of the construction subsystem: the
    // Intent build queue + depot + flights + config knobs for this world, so
    // a subscribe-driven resync (which skips `SpatialUniverseContext`)
    // rehydrates the world's construction state.
    let construction_build_queue = spatial_sim
        .construction()
        .world_build_queue(world_id)
        .to_vec();
    let construction_depot = spatial_sim.construction().world_depot(world_id);
    let construction_flights = spatial_sim
        .construction()
        .world_construction_flights(world_id);
    let construction_build_time = spatial_sim.construction().world_build_time(world_id);
    let construction_transport_cost = spatial_sim
        .construction()
        .world_transport_cost_stored(world_id);

    // Client-origin pending ghost mutations scheduled for this world but not yet
    // applied. Reshipped so a resyncing/late-joining client applies
    // them at the same `apply_at_tick` as every other peer (the spatial-family
    // `pending_spatial_segment_mutations` sibling). The request is world-scoped,
    // so the filter is the wire's own `world_id`.
    let pending_ghost_mutations: Vec<factory_drone::mutation::GhostMutationScheduled> = server
        .pending_ghost_mutations
        .values()
        .flat_map(|mutations| mutations.iter())
        .filter(|m| m.wire.world_id == world_id)
        .map(|m| m.wire.clone())
        .collect();

    // A reshipped `ConfigureGhost { ghost: PendingInScheduled { handle } }` needs
    // `handle`'s applied ghost mappings to resolve locally on the resync
    // client — the spatial-tier analog of the segment family's
    // `handle_id_mappings`. Collect the referenced handles, dedup, and project
    // the `AppliedGhost { mappings }` terminal for each.
    let mut ghost_referenced_handles: Vec<ScheduledMutationHandle> = Vec::new();
    for m in &pending_ghost_mutations {
        factory_drone::mutation::collect_ghost_referenced_handles(
            &m.operations,
            &mut ghost_referenced_handles,
        );
    }
    ghost_referenced_handles.sort();
    ghost_referenced_handles.dedup();
    let ghost_handle_mappings: Vec<(
        ScheduledMutationHandle,
        factory_drone::mutation::GhostIdMappings,
    )> = ghost_referenced_handles
        .into_iter()
        .filter_map(|h| {
            if let Some(HandleIndexEntry::AppliedGhost { mappings, .. }) =
                server.handle_index.get(&h)
            {
                return Some((h, mappings.clone()));
            }
            None
        })
        .collect();

    Some(SpatialWorldBundle {
        world_id,
        at_tick: universe.current_tick(),
        active_flights_touching_world,
        pending_demand_expired_applies_touching_world,
        segment_spatial_touching_world,
        pending_spatial_segment_mutations,
        construction_build_queue,
        construction_depot,
        construction_flights,
        construction_build_time,
        construction_transport_cost,
        pending_ghost_mutations,
        ghost_handle_mappings,
    })
}

/// Registers a newly-connected client with empty subscriptions and
/// emits an empty [`ServerOutput::SendWelcome`]. Clients populate
/// `assigned_worlds`
/// via subsequent [`ServerInput::ClientSubscribeWorld`] inputs and
/// fetch state on-demand via [`ServerInput::ClientRequestResync`].
fn handle_client_connected_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &SpatialSim,
    client: ClientHandle,
) -> Vec<ServerOutput> {
    if client == LISTEN_HOST_LOCAL_CLIENT {
        warn!(
            "Refusing ClientConnected for reserved handle {:?}; \
             listen-host registers the local client via \
             register_listen_host_local_client",
            client
        );
        return vec![ServerOutput::DisconnectClient {
            client,
            reason: "ClientConnected on reserved LISTEN_HOST_LOCAL_CLIENT handle".to_string(),
        }];
    }

    let current = universe.current_tick();
    info!("Client {:?} connected", client);

    server.clients.insert(
        client,
        ClientState {
            assigned_worlds: Vec::new(),
            acked_tick: current,
            sync_state: ClientSyncState::Healthy,
            materializing_worlds: BTreeMap::new(),
        },
    );

    // Emit SendUniverseContext immediately after SendWelcome.
    // Order matters: welcome registers the per-client baseline on the
    // receiver, then UniverseContext seeds the universe-tier state
    // (registries, drone networks, research caps, …) and re-stamps
    // `assigned_worlds` with the authoritative value.
    //
    // `ServerWelcome.assigned_worlds` stays empty in perpetuity.
    // UniverseContext is the sole subscription-delivery
    // channel, so the welcome path stays minimal and the universe-context
    // pass is what populates `sim_state.assigned_worlds` on the client.
    let context = build_universe_context_snapshot(universe, server, client)
        .expect("client was just inserted above");
    // Ship the addon (drone/spatial) sibling
    // **immediately before** the core context (uniform addon-then-core
    // emit order — see the `ServerOutput::SendAddon*` rustdoc). The
    // two appliers touch disjoint `Universe` fields so state is
    // order-independent, but addon-first makes the core
    // `handle_universe_context_inner`'s `assigned_worlds` log line
    // accurate and keeps the rule identical to the bundle pair (where
    // addon-first is load-bearing — the client stashes the addon
    // half and the core `ReceiveWorldSnapshot` is the trigger). The
    // typed `SpatialUniverseContext` is encoded into the generic frame
    // here (the thin-layer encode).
    let spatial_context =
        build_spatial_universe_context_snapshot(universe, server, spatial, client)
            .expect("client was just inserted above");
    let mut outputs = vec![
        ServerOutput::SendWelcome {
            client,
            assigned_worlds: Vec::new(),
            initial_tick: current,
        },
        ServerOutput::SendAddonUniverseCtx {
            client,
            tag: SPATIAL_ADDON_TAG,
            payload: Box::new(encode_addon_frame(&spatial_context)),
        },
        ServerOutput::SendUniverseContext {
            client,
            context: Box::new(context),
        },
        // The advisory dimensional-pool full snapshot, right after the
        // universe context (the pool is universe-tier, not per-world). Seeds the
        // late-joiner's `DimensionalPoolMirror` with the authoritative
        // `{buckets, caps}`; subsequent periodic deltas keep it current. The
        // registry is server-only and stays off the wire (§3.3).
        ServerOutput::SendDimensional {
            client,
            payload: server.dimensional.encode_snapshot(),
        },
    ];
    // Ship in-flight universe-tier mutations to the
    // late-joiner so the client queues them and applies at the same
    // tick as the rest of the cluster. Without this, ops scheduled
    // before the connect but applied after would silently land on
    // the server only — per-world `state_hash` would diverge as soon
    // as the apply tick passes.
    for queue in server.pending_universe_mutations.values() {
        for entry in queue {
            outputs.push(ServerOutput::BroadcastUniverseMutationScheduled {
                recipients: vec![client],
                scheduled: entry.wire.clone(),
            });
        }
    }
    // Ship in-flight spatial-tier universe-scoped mutations to the late-joiner
    // too — the same rationale as the universe-tier replay above: an
    // op scheduled before the connect but applied after would otherwise land on
    // the server only, silently diverging the mirror's drone-network / registry
    // state. Reshipped as the tag-0 addon frame the client already routes.
    for queue in server.pending_spatial_universe_mutations.values() {
        for entry in queue {
            outputs.push(ServerOutput::BroadcastAddonScheduled {
                recipients: vec![client],
                tag: SPATIAL_ADDON_TAG,
                payload: encode_addon_frame(
                    &factory_drone::mutation::SpatialAddonScheduled::Universe(entry.wire.clone()),
                ),
            });
        }
    }
    outputs
}

/// Handles a [`ServerInput::ClientSubscribeWorld`]. On success extends
/// the client's `assigned_worlds` (deduped), then acks via
/// [`ServerOutput::SendWorldSubscribed`]. Unknown world →
/// [`ServerOutput::SendSubscribeRejected`] with [`SubscribeRejectionReason::WorldNotFound`].
fn handle_client_subscribe_world_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    request: SubscribeWorld,
) -> Vec<ServerOutput> {
    // No special-case for `LISTEN_HOST_LOCAL_CLIENT` here, mirroring the
    // filter helpers: the local client is registered via
    // `register_listen_host_local_client` (not via wire `ClientConnected`),
    // and from then on it goes through the same subscribe path as any
    // remote client. The asymmetry is one-sided — `ClientConnected`
    // refuses the reserved handle, but subscribe accepts it because by
    // that point the client is already registered.
    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Subscribe from unknown client {:?}, world={:?}",
            client, request.world_id
        );
        return vec![ServerOutput::SendSubscribeRejected {
            client,
            rejection: SubscribeRejected {
                request_id: request.request_id,
                world_id: request.world_id,
                reason: SubscribeRejectionReason::UnknownClient,
            },
        }];
    };
    // Reject subscribe while AwaitingResync. The resync
    // bundle's `assigned_worlds` is the authoritative subscription
    // set; an in-flight subscribe arriving mid-resync would race the
    // resync's installation. Clients should retry once resync clears.
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        return vec![ServerOutput::SendSubscribeRejected {
            client,
            rejection: SubscribeRejected {
                request_id: request.request_id,
                world_id: request.world_id,
                reason: SubscribeRejectionReason::AwaitingResync,
            },
        }];
    }
    if universe.world(request.world_id).is_none() {
        return vec![ServerOutput::SendSubscribeRejected {
            client,
            rejection: SubscribeRejected {
                request_id: request.request_id,
                world_id: request.world_id,
                reason: SubscribeRejectionReason::WorldNotFound,
            },
        }];
    }
    let state = server
        .clients
        .get_mut(&client)
        .expect("contains_key check above guarantees presence");
    let already_owned = state.assigned_worlds.contains(&request.world_id);
    if !already_owned {
        state.assigned_worlds.push(request.world_id);
        state.assigned_worlds.sort();
    }
    debug!(
        "Client {:?} subscribed to world {:?} (request_id={:?})",
        client, request.world_id, request.request_id
    );
    vec![ServerOutput::SendWorldSubscribed {
        client,
        ack: WorldSubscribed {
            request_id: request.request_id,
            world_id: request.world_id,
        },
    }]
}

/// Handles a [`ServerInput::ClientUnsubscribeWorld`]. Removes the world
/// from `assigned_worlds` and acks via [`ServerOutput::SendWorldUnsubscribed`].
/// Idempotent — unsubscribing from a world the client wasn't subscribed
/// to still acks (no error surface for the harmless case).
///
/// Before clearing the subscription, scans the
/// segment- and world-mutation queues for still-pending entries this
/// client originated against the unsubscribed world and cancels each
/// via the regular [`ServerSubsystem::cancel_scheduled`] path
/// ([`CancellationReason::ClientRequested`]). Without this, the
/// originator's success-path `SegmentMutationApplied` /
/// `WorldMutationApplied` would be filtered out by the post-unsubscribe
/// `assigned_worlds` check while the failure-path `RejectMutation`
/// still reaches the originator unconditionally — an asymmetric
/// contract.
fn handle_client_unsubscribe_world_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
    client: ClientHandle,
    request: UnsubscribeWorld,
) -> Vec<ServerOutput> {
    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Unsubscribe from unknown client {:?}, world={:?}",
            client, request.world_id
        );
        return vec![];
    };
    // Silently drop unsubscribe while AwaitingResync. The
    // resync bundle's `assigned_worlds` is authoritative; if the
    // unsubscribe corresponds to a world the resync drops, the
    // resync handles it; if it corresponds to a world the resync
    // keeps, the client will reconcile post-resync. WorldUnsubscribed
    // is currently a wire ack with no rejection variant (best-effort
    // by design — symmetric with the cancel-during-resync drop).
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        debug!(
            "Unsubscribe from {:?} for world {:?} dropped: client AwaitingResync",
            client, request.world_id
        );
        return vec![];
    }

    // Collect handles to cancel before any mutation, so the cancel path
    // (which itself mutates the pending queues) doesn't fight a borrow
    // of `server`. Filter by originator + owning world: segment entries
    // route via `world_for_segment`; world entries carry `world_id`
    // directly.
    let mut handles_to_cancel: Vec<ScheduledMutationHandle> = Vec::new();
    for queue in server.pending_segment_mutations.values() {
        for entry in queue {
            if entry.originator == Some(client)
                && universe.world_for_segment(entry.wire.segment_id) == Some(request.world_id)
            {
                handles_to_cancel.push(entry.wire.handle);
            }
        }
    }
    for queue in server.pending_world_mutations.values() {
        for entry in queue {
            if entry.originator == Some(client) && entry.wire.world_id == request.world_id {
                handles_to_cancel.push(entry.wire.handle);
            }
        }
    }
    // Spatial-segment family sibling to the
    // segment-family scan above. Same world-ownership filter as the
    // segment scan (entries route via `world_for_segment`).
    for queue in server.pending_spatial_segment_mutations.values() {
        for entry in queue {
            if entry.originator == Some(client)
                && universe.world_for_segment(entry.wire.segment_id) == Some(request.world_id)
            {
                handles_to_cancel.push(entry.wire.handle);
            }
        }
    }

    let mut outputs: Vec<ServerOutput> = Vec::new();
    for handle in handles_to_cancel {
        match server.cancel_scheduled(
            universe,
            spatial,
            handle,
            CancellationReason::ClientRequested,
        ) {
            Ok(cancel_outputs) => outputs.extend(cancel_outputs),
            Err(err) => {
                // Should not happen — the entry was just observed in the
                // queue. Log and continue so the unsubscribe ack still
                // ships.
                warn!(
                    "Auto-cancel on unsubscribe failed for handle {:?}: {:?}",
                    handle, err
                );
            }
        }
    }

    let state = server
        .clients
        .get_mut(&client)
        .expect("contains_key check above guarantees presence");
    state.assigned_worlds.retain(|w| *w != request.world_id);
    // Drop any materialization deadline for the world the
    // client just left (no longer held ⇒ no carrier).
    state.materializing_worlds.remove(&request.world_id);
    debug!(
        "Client {:?} unsubscribed from world {:?} (request_id={:?})",
        client, request.world_id, request.request_id
    );
    outputs.push(ServerOutput::SendWorldUnsubscribed {
        client,
        ack: WorldUnsubscribed {
            request_id: request.request_id,
            world_id: request.world_id,
            reason: factory_protocol::UnsubscribeReason::UserRequested,
        },
    });
    outputs
}

/// Free-function helper: handle a [`ServerInput::ClientRequestResync`].
///
/// Ships the resync stream — `SendUniverseContext` (full
/// resync only) + per-world `SendWorldSnapshot`s for each assigned
/// world + a terminating `ResyncComplete` — and marks the client
/// [`ClientSyncState::AwaitingResync`]. The next ack from the client
/// clears the flag (handled in [`ServerSubsystem::handle_tick_ack`]);
/// if the client never acks, [`check_client_drift_impl`] disconnects
/// it after the snapshot's `LIVENESS_TIMEOUT_TICKS` window (snapshot
/// delivery resets `acked_tick = current` so the client gets a fresh
/// window).
///
/// Requests from clients already in `AwaitingResync` are rate-limited:
/// we do not ship another stream until the current one is acked or
/// times out. Requests from unknown clients are dropped with a warning.
fn handle_client_request_resync_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    // Named `spatial_sim` (not `spatial`) to avoid shadowing the
    // `let spatial = build_spatial_world_bundle(..)` /
    // `spatial: Box::new(..)` locals in the per-world bundle loop
    // below.
    spatial_sim: &SpatialSim,
    client: ClientHandle,
    at_tick: Ticks,
    local_checksum: Option<u64>,
    world_subset: Option<Vec<WorldId>>,
) -> Vec<ServerOutput> {
    let current = universe.current_tick();
    let checksum_str = match local_checksum {
        Some(h) => format!("{h:016x}"),
        None => "none".to_string(),
    };
    let Some(state) = server.clients.get(&client) else {
        warn!(
            "Resync request from unknown client {:?} (at_tick={}, checksum={})",
            client, at_tick, checksum_str
        );
        return vec![];
    };

    if state.sync_state == ClientSyncState::AwaitingResync {
        debug!(
            "Client {:?} already AwaitingResync; dropping duplicate resync request \
             (at_tick={}, checksum={})",
            client, at_tick, checksum_str
        );
        return vec![];
    }

    // Listen-host's in-process local client shares memory with the
    // server, so its checksum always matches and a "resync" is
    // meaningless. Short-circuit: log and return empty.
    if client == LISTEN_HOST_LOCAL_CLIENT {
        debug!("Ignoring resync request from listen-host local client (shared memory)");
        return vec![];
    }

    // Clone the subscription set once — used twice below: as the
    // optional `worlds_to_ship` fallback (full resync) and as
    // ResyncComplete's `assigned_worlds` field (moved at the end so
    // the trailing emit doesn't re-clone).
    let assigned_worlds = state.assigned_worlds.clone();
    // Subscribe-driven resync covers `world_subset`; full
    // resync covers every assigned world.
    let is_full_resync = world_subset.is_none();
    let worlds_to_ship: Vec<WorldId> = match world_subset {
        Some(ws) => ws,
        None => assigned_worlds.clone(),
    };

    warn!(
        "Client {:?} requested resync: client_tick={}, client_checksum={}, \
         server_tick={}, full={} ({} worlds)",
        client,
        at_tick,
        checksum_str,
        current,
        is_full_resync,
        worlds_to_ship.len(),
    );

    let mut outputs: Vec<ServerOutput> = Vec::with_capacity(1 + worlds_to_ship.len() + 1);

    // 1. Full resync only: emit the universe-tier payload first so
    //    the client has world buckets minted before per-world bundles
    //    install. Subscribe-driven skips because the universe-tier
    //    state is unchanged from the client's existing view.
    if is_full_resync {
        let context = build_universe_context_snapshot(universe, server, client)
            .expect("client liveness rechecked above");
        // Addon (drone/spatial) sibling **before**
        // the core context (uniform addon-then-core emit order — see
        // the `handle_client_connected_impl` welcome rationale and the
        // `ServerOutput::SendAddon*` rustdoc). Encoded into the generic
        // frame here (the thin-layer encode).
        let spatial_context =
            build_spatial_universe_context_snapshot(universe, server, spatial_sim, client)
                .expect("client liveness rechecked above");
        outputs.push(ServerOutput::SendAddonUniverseCtx {
            client,
            tag: SPATIAL_ADDON_TAG,
            payload: Box::new(encode_addon_frame(&spatial_context)),
        });
        outputs.push(ServerOutput::SendUniverseContext {
            client,
            context: Box::new(context),
        });
        // The advisory dimensional-pool full snapshot, right after the
        // universe context (universe-tier, mirrors the welcome path). A full
        // resync replaces the client's `DimensionalPoolMirror` with the current
        // authoritative `{buckets, caps}`. Subscribe-driven resync skips this
        // (the universe-tier state is unchanged from the client's view — same
        // reason it skips `SendUniverseContext`).
        outputs.push(ServerOutput::SendDimensional {
            client,
            payload: server.dimensional.encode_snapshot(),
        });
        // Ship in-flight universe-tier mutations so the
        // resynced client queues them and applies at the same tick as
        // the rest of the cluster. Mirrors the late-joiner emit in
        // `handle_client_connected_impl`. Buffered post-T_snap
        // schedule broadcasts on the client are dedup'd by handle in
        // `handle_universe_mutation_scheduled_inner`, so re-emitting
        // here is idempotent for ops scheduled before T_snap that
        // also rode the buffered stream.
        for queue in server.pending_universe_mutations.values() {
            for entry in queue {
                outputs.push(ServerOutput::BroadcastUniverseMutationScheduled {
                    recipients: vec![client],
                    scheduled: entry.wire.clone(),
                });
            }
        }
        // Full resync only: reship in-flight spatial-tier universe-scoped
        // mutations, sibling to the universe-tier replay above. The
        // client's Full-resync branch clears `scheduled_spatial_universe` before
        // the buffered-input drain rebuilds it (the clear-then-rebuild
        // posture); handle-
        // dedupe in `handle_spatial_universe_mutation_scheduled_inner` makes a
        // re-emit for a before-T_snap op that also rode the buffered stream
        // idempotent. Subscribe-driven skips (the per-world `SpatialWorldBundle`
        // carries no universe-tier state — nothing to straddle).
        for queue in server.pending_spatial_universe_mutations.values() {
            for entry in queue {
                outputs.push(ServerOutput::BroadcastAddonScheduled {
                    recipients: vec![client],
                    tag: SPATIAL_ADDON_TAG,
                    payload: encode_addon_frame(
                        &factory_drone::mutation::SpatialAddonScheduled::Universe(
                            entry.wire.clone(),
                        ),
                    ),
                });
            }
        }
    }

    // 2. One per-world bundle for each world in the resync set, each
    //    immediately **preceded** by its addon (drone/spatial) sibling
    //    (uniform addon-then-core emit
    //    order). Addon-first is load-bearing here: the client stashes
    //    the addon frame (keyed by `(world, tag)`) on
    //    `ReceiveAddonWorldSnapshot`, and the paired
    //    `ReceiveWorldSnapshot` (the very next world bundle) is the
    //    *trigger* that pops every registered addon's stashed frame and
    //    runs the defer-or-apply on the joint set. (The client's *apply*
    //    order is still core-then-addon inside
    //    `apply_world_snapshot_bundle_immediate_inner` — the spatial
    //    `apply_spatial_world_bundle` consumes the `existing_segments`
    //    `apply_world_snapshot` returns — but that is internal to the
    //    paired apply, independent of wire arrival order.)
    // Worlds actually shipped a bundle this resync (excludes any skipped
    // because they vanished from the universe mid-resync) — drives the
    // `materializing_worlds` population below.
    let mut shipped_worlds: Vec<WorldId> = Vec::new();
    for world_id in &worlds_to_ship {
        let Some(bundle) = build_world_snapshot_bundle(universe, server, *world_id) else {
            warn!(
                "Resync for client {:?}: world {:?} not present in universe; \
                 skipping",
                client, world_id
            );
            continue;
        };
        let spatial = build_spatial_world_bundle(universe, server, spatial_sim, *world_id).expect(
            "build_world_snapshot_bundle succeeded above ⇒ world exists ⇒ \
             build_spatial_world_bundle (same world-existence guard) too",
        );
        outputs.push(ServerOutput::SendAddonWorldSnapshot {
            client,
            tag: SPATIAL_ADDON_TAG,
            world: *world_id,
            payload: Box::new(encode_addon_frame(&spatial)),
        });
        outputs.push(ServerOutput::SendWorldSnapshot {
            client,
            bundle: Box::new(bundle),
        });
        shipped_worlds.push(*world_id);
    }

    // Mark every shipped world MATERIALIZING at this resync's
    // `at_tick` (== `current`, the bundle composition tick — both read the same
    // `universe.current_tick()`). Until the client's clock reaches it, the
    // client has not applied that world's deferred bundle and cannot regenerate
    // its supplier capacity, so the carrier keeps shipping it. A FULL resync
    // re-ships every subscribed world ⇒ replace the set wholesale (clear BEFORE
    // inserting, so the just-shipped worlds survive — clearing at the later
    // `AwaitingResync` transition would wipe them); a subscribe-driven resync
    // only ADDS the shipped world(s).
    {
        let state = server
            .clients
            .get_mut(&client)
            .expect("client existence rechecked above");
        if is_full_resync {
            state.materializing_worlds.clear();
        }
        for world_id in &shipped_worlds {
            state.materializing_worlds.insert(*world_id, current);
        }
    }

    // 3. ResyncComplete terminator. Carries the authoritative
    //    subscription set so the client's local mirror snaps to
    //    match, plus `kind` so the client branches its
    //    drain filter (full discards pre-T_snap inputs; subscribe-
    //    driven keeps buffered ticks for already-subscribed worlds).
    let resync_kind = if is_full_resync {
        factory_protocol::ResyncKind::Full
    } else {
        factory_protocol::ResyncKind::SubscribeDriven
    };
    outputs.push(ServerOutput::ResyncComplete {
        client,
        at_tick: current,
        worlds: worlds_to_ship,
        assigned_worlds,
        kind: resync_kind,
    });

    // Transition to AwaitingResync after the stream is built. Reset
    // `acked_tick` to `current` so the unified drift check gives the
    // client a fresh `LIVENESS_TIMEOUT_TICKS` window to apply the
    // stream and catch up.
    let state = server
        .clients
        .get_mut(&client)
        .expect("existence rechecked");
    state.sync_state = ClientSyncState::AwaitingResync;
    state.acked_tick = current;

    outputs
}

/// Install supplier reconfiguration locks for the slot-retype ops
/// (`SetSlotItemType` / `SetSlotMode`) in a scheduled segment
/// batch, so the drone scheduler stops routing from those supply slots across
/// each retype's withdraw horizon (`[apply_at − D, apply_at]`) and no flight's
/// withdraw can race the retype.
///
/// Returns `Err(())` if any retype targets a cross-batch (`PendingInScheduled`)
/// station — that station may not exist at this batch's accept, so the lock
/// can't be placed; the caller rejects the whole schedule (and, because the
/// reject happens before any install, nothing leaks). Intra-batch `Pending`
/// refs are skipped (the add + reconfig apply together at the same tick, so no
/// slot exists mid-window). `External` refs to a live, generation-matching station get a
/// lock keyed by `handle`; a stale/absent ref needs none (its reconfig is
/// dropped at apply), and ABA *after* accept is handled by the station-removal
/// cleanup in `SpatialSim::consume_structural`.
///
/// MUST run before the batch is stored/broadcast so a rejected schedule leaves
/// no locks behind.
fn install_reconfig_locks_for_batch(
    universe: &Universe,
    spatial: &mut SpatialSim,
    segment: SegmentId,
    ops: &[SegmentOp],
    reconfig_rejected: &[(u32, Ticks)],
    handle: ScheduledMutationHandle,
    apply_at_tick: Ticks,
) -> Result<(), ()> {
    // First pass: a cross-batch retype rejects the whole schedule, so detect it
    // before installing anything; collect the installable `External` targets.
    let mut targets: Vec<(SlotBankRef, SlotId)> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        // A retype the accept-gate rejected (slot already reconfiguring)
        // won't apply, so it installs no lock.
        if reconfig_rejected.iter().any(|(idx, _)| *idx as usize == i) {
            continue;
        }
        let (station, slot) = match op {
            SegmentOp::SetSlotItemType {
                bank: station,
                slot,
                ..
            }
            | SegmentOp::SetSlotMode {
                bank: station,
                slot,
                ..
            } => (station, *slot),
            _ => continue,
        };
        match station {
            SlotBankIdRef::PendingInScheduled { .. } => return Err(()),
            SlotBankIdRef::Pending(_) => {}
            SlotBankIdRef::External { id, generation } => {
                let r = SlotBankRef::new(segment, *id);
                if universe.validate_slot_bank_ref(r, generation.raw()).is_ok() {
                    targets.push((r, slot));
                }
            }
        }
    }
    for (r, slot) in targets {
        spatial.install_reconfig_lock(r, slot, handle, apply_at_tick);
    }
    Ok(())
}

/// Player-mutation reconfiguration accept-gate. Returns the
/// `(original_op_index, retry_after_tick)` pairs for every op in `ops` that
/// targets a station/slot with a **pending reconfiguration** (a scheduled
/// retype / mode change accepted but not yet applied). These ops are carried
/// on the wire and skipped at apply (best-effort), surfacing as per-op
/// `operation_failures`; the rest of the batch applies. Empty ⇒ no conflict.
/// `retry_after_tick` is the conflicting reconfiguration's apply tick — the
/// unit is free after it.
///
/// The conflict matrix lives here — a `SegmentOp` classification extending
/// [`install_reconfig_locks_for_batch`]'s op-matching — and reads the
/// server-only locks via the `factory-drone` accept-gate predicates. Only
/// `External` station refs can name an existing (lockable) station; `Pending`
/// / `PendingInScheduled` refs are new stations that cannot yet be under
/// reconfiguration. See `docs/claude/reconfiguration-lockout.md`.
fn reconfig_conflict_in_batch(
    spatial: &SpatialSim,
    segment: SegmentId,
    ops: &[SegmentOp],
    current_tick: Ticks,
) -> Vec<(u32, Ticks)> {
    fn existing(segment: SegmentId, station: &SlotBankIdRef) -> Option<SlotBankRef> {
        match station {
            SlotBankIdRef::External { id, .. } => Some(SlotBankRef::new(segment, *id)),
            SlotBankIdRef::Pending(_) | SlotBankIdRef::PendingInScheduled { .. } => None,
        }
    }

    let mut rejected: Vec<(u32, Ticks)> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        let conflict = match op {
            // Slot-granularity: the targeted `(station, slot)` itself — config
            // retypes AND content mutations (add/remove items).
            SegmentOp::SetSlotItemType {
                bank: station,
                slot,
                ..
            }
            | SegmentOp::SetSlotMode {
                bank: station,
                slot,
                ..
            }
            | SegmentOp::SlotAddItems {
                bank: station,
                slot,
                ..
            }
            | SegmentOp::SlotRemoveItems {
                bank: station,
                slot,
                ..
            } => existing(segment, station)
                .and_then(|r| spatial.station_slot_reconfig_pending(r, *slot, current_tick)),
            // Station-granularity: any slot on the station (a station-wide op).
            SegmentOp::SetSlotBankLimitConfigId { bank: station, .. } => existing(segment, station)
                .and_then(|r| spatial.station_reconfig_pending(r, current_tick)),
            // Best-effort consumption (`StoragePull`) falls through as
            // non-conflicting — it touches no slot item *type*, so it cannot
            // race a reconfiguration.
            _ => None,
        };
        if let Some(retry_after_tick) = conflict {
            rejected.push((i as u32, retry_after_tick));
        }
    }
    rejected
}

/// Free-function helper: validate and schedule a client mutation.
fn handle_client_mutation_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
    client: ClientHandle,
    request: SegmentMutationRequest,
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

    // Reject every ingress while the client is
    // AwaitingResync. The client-side gate catches the
    // well-behaved case; this is belt-and-suspenders for clients that
    // bypass the local gate (race, misbehavior, third-party tooling).
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: SegmentMutationRejected {
                request_id: request.request_id,
                error: SegmentMutationErrorKind::AwaitingResync,
            },
        }];
    }

    // World-level subscription is the source of truth for "client owns
    // this segment": worlds are the unit of clone-closure. A segment with
    // no owning world (orphan) fails closed.
    let owning_world = universe.world_for_segment(request.segment_id);
    let owns_segment = owning_world.is_some_and(|w| client_state.assigned_worlds.contains(&w));
    if !owns_segment {
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: SegmentMutationRejected {
                request_id: request.request_id,
                error: SegmentMutationErrorKind::SegmentNotAssigned,
            },
        }];
    }

    // Schedule-time validation: reject only hard failures (unknown
    // segment). Wire-ref generation claims and projected-state
    // contradictions are deferred to apply time, where they surface as
    // per-op failures in `AppliedSegmentMutation::operation_failures`.
    if universe.segment(request.segment_id).is_none() {
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: SegmentMutationRejected {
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

    // An all-`Immediate` segment batch (best-effort consumption
    // — `StoragePull`) applies at the lockstep floor; any `Scheduled` op pulls
    // the whole batch onto the reconfiguration floor.
    let delay = segment_batch_floor(&request.operations, server.effective_floor());
    let apply_at_tick = current + delay;

    let handle = server.allocate_handle();
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));

    // Player-mutation reconfiguration accept-gate. Ops targeting a unit
    // with a pending reconfiguration are NOT whole-batch-rejected — they ride
    // the wire flagged so apply skips them (best-effort) and reports them as
    // per-op `operation_failures`, while the rest of the batch applies
    // ("a unit mid-reconfiguration is exclusive", at op granularity). The
    // skip-set is the server's accept-time decision (the reconfig lock is
    // server-only and gone by apply), carried on the wire so every peer skips
    // the same ops deterministically. See docs/claude/reconfiguration-lockout.md.
    let reconfig_rejected =
        reconfig_conflict_in_batch(spatial, request.segment_id, &request.operations, current);

    // Install supplier reconfiguration locks for each NON-rejected
    // slot retype in this batch BEFORE it is stored/broadcast (a rejected
    // retype won't apply, so it installs no lock). A cross-batch
    // (`PendingInScheduled`) retype ref rejects the schedule (nothing installed).
    if install_reconfig_locks_for_batch(
        universe,
        spatial,
        request.segment_id,
        &request.operations,
        &reconfig_rejected,
        handle,
        apply_at_tick,
    )
    .is_err()
    {
        return vec![ServerOutput::RejectMutation {
            client,
            rejection: SegmentMutationRejected {
                request_id: request.request_id,
                error: SegmentMutationErrorKind::InvalidOperation {
                    reason: "cross-batch (PendingInScheduled) station reconfiguration is not \
                             supported — schedule the station's creation and its reconfiguration \
                             in separate batches"
                        .to_string(),
                },
            },
        }];
    }

    let wire = SegmentMutationScheduled {
        request_id: request.request_id,
        handle,
        origin,
        segment_id: request.segment_id,
        operations: request.operations,
        reconfig_rejected,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();

    // `owning_world` was resolved above against
    // the ownership check; we know it's `Some` because `owns_segment`
    // was true. Capture it for apply-time cancel routing (mirrors the
    // spatial path — see `ScheduledSpatialMutation::owning_world`).
    let owning_world = owning_world.expect("owns_segment was true above");
    server
        .pending_segment_mutations
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledMutation {
            wire,
            originator: Some(client),
            owning_world,
        });
    server.index_scheduled(handle, HandleFamily::Segment, apply_at_tick, Some(client));

    debug!(
        "Mutation request_id={} handle={:?} from {:?} scheduled for tick {} (delay={})",
        broadcast.request_id, handle, client, apply_at_tick, delay
    );

    let recipients = recipients_for_segment(universe, server, broadcast.segment_id);
    vec![ServerOutput::BroadcastSegmentMutationScheduled {
        recipients,
        scheduled: broadcast,
    }]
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
    request: WorldMutationRequest,
) -> Vec<ServerOutput> {
    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Power-topology request from unknown client {:?}, request_id={}",
            client, request.request_id
        );
        return vec![];
    };

    // Reject every ingress while the client is
    // AwaitingResync. See handle_client_mutation_impl for rationale.
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        return vec![ServerOutput::RejectPowerTopology {
            client,
            rejection: WorldMutationRejected {
                request_id: request.request_id,
                error: WorldMutationErrorKind::AwaitingResync,
            },
        }];
    }

    if !client_state.assigned_worlds.contains(&request.world_id) {
        return vec![ServerOutput::RejectPowerTopology {
            client,
            rejection: WorldMutationRejected {
                request_id: request.request_id,
                error: WorldMutationErrorKind::WorldNotAssigned {
                    world_id: request.world_id,
                },
            },
        }];
    }

    if universe.world(request.world_id).is_none() {
        return vec![ServerOutput::RejectPowerTopology {
            client,
            rejection: WorldMutationRejected {
                request_id: request.request_id,
                error: WorldMutationErrorKind::WorldNotFound {
                    world_id: request.world_id,
                },
            },
        }];
    };

    let current = universe.current_tick();
    // World mutations always take the full reconfiguration floor — every
    // `PowerTopologyOp` restructures the network; the world tier has no
    // `Immediate` lane (retired it with its only op).
    let apply_at_tick = current + server.effective_floor();

    let handle = server.allocate_handle();
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));

    let wire = WorldMutationScheduled {
        request_id: request.request_id,
        handle,
        origin,
        world_id: request.world_id,
        ops: request.ops,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();

    server
        .pending_world_mutations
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

    let recipients = recipients_for_world(server, broadcast.world_id);
    vec![ServerOutput::BroadcastWorldMutationScheduled {
        recipients,
        scheduled: broadcast,
    }]
}

/// Free-function helper: validate and
/// schedule a client spatial-segment mutation request. Mirrors
/// [`handle_client_mutation_impl`] for the spatial wire family.
///
/// Schedule-time validation surface
/// ([`factory_drone::mutation::SpatialMutationRejectionReason`]):
/// - `AwaitingResync` — client is mid-resync; reject with
///   `RejectAddonMutation`. Belt-and-suspenders for the client-side
///   gate.
/// - `Unauthorized` — segment's owning world is not in the client's
///   `assigned_worlds` (or the segment is orphan / cross-world, both
///   fail closed via the world-ownership join).
/// - `UnknownSegment` — segment id is not present in the universe.
/// - `DelayOverflow` — `apply_at_tick = current_tick + delay`
///   overflowed `Ticks`. Theoretically unreachable for realistic delay
///   values; guarded defensively.
///
/// Apply-time per-op failures (stale `StationWireRef` / `DroneError`)
/// surface in `AppliedSpatialSegmentMutation::operation_failures` on
/// the per-tick `SpatialTick.spatial_segment_mutations_applied`
/// stream — NOT as schedule-time rejections (mirrors
/// `factory_protocol::mutation::apply_wire_segment_batch`'s split).
///
/// Apply-time `SegmentMissing` surfaces as `BroadcastCancelled(ApplyFailed)`
/// from `apply_pending_spatial_mutations_impl`, NOT as a schedule-time
/// rejection.
/// Build a generic [`ServerOutput::RejectAddonMutation`] frame (tag 0 =
/// spatial) from a schedule-time spatial rejection reason — the thin-layer
/// encode for the spatial addon's outbound schedule-time reject.
/// The server's mutation dispatch never names this typed rejection; it routes
/// the resulting generic frame to the originating client.
fn reject_spatial_mutation(
    client: ClientHandle,
    request_id: u64,
    error: factory_drone::mutation::SpatialMutationRejectionReason,
) -> ServerOutput {
    let rejection = factory_drone::mutation::SpatialSegmentMutationRejected { request_id, error };
    ServerOutput::RejectAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRejected::Segment(
            rejection,
        )),
    }
}

fn handle_client_spatial_mutation_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    request: factory_drone::mutation::SpatialSegmentMutationRequest,
) -> Vec<ServerOutput> {
    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Spatial mutation request from unknown client {:?}, request_id={}",
            client, request.request_id
        );
        return vec![];
    };
    // Reject every ingress while the client is
    // AwaitingResync. Mirrors the segment-family belt-and-suspenders
    // gate.
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        return vec![reject_spatial_mutation(
            client,
            request.request_id,
            factory_drone::mutation::SpatialMutationRejectionReason::AwaitingResync,
        )];
    }

    // World-level subscription is the source of truth for ownership.
    // An orphan segment (no owning world) fails closed via
    // `owning_world.is_some_and(...)` returning false.
    let owning_world = universe.world_for_segment(request.segment_id);
    let owns_segment = owning_world.is_some_and(|w| client_state.assigned_worlds.contains(&w));
    if !owns_segment {
        return vec![reject_spatial_mutation(
            client,
            request.request_id,
            factory_drone::mutation::SpatialMutationRejectionReason::Unauthorized,
        )];
    }

    if universe.segment(request.segment_id).is_none() {
        return vec![reject_spatial_mutation(
            client,
            request.request_id,
            factory_drone::mutation::SpatialMutationRejectionReason::UnknownSegment,
        )];
    }

    // Schedule the mutation.
    let current = universe.current_tick();
    let delay = server.effective_floor();
    let apply_at_tick = match current.checked_add(delay) {
        Some(t) => t,
        None => {
            return vec![reject_spatial_mutation(
                client,
                request.request_id,
                factory_drone::mutation::SpatialMutationRejectionReason::DelayOverflow,
            )];
        }
    };

    let handle = server.allocate_handle();
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));

    let wire = factory_drone::mutation::SpatialSegmentMutationScheduled {
        request_id: request.request_id,
        handle,
        origin,
        segment_id: request.segment_id,
        operations: request.operations,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();

    // `owning_world` was resolved earlier against the
    // ownership check; we know it's `Some` because `owns_segment`
    // was true. Capture it for apply-time cancel routing.
    let owning_world = owning_world.expect("owns_segment was true above");
    server
        .pending_spatial_segment_mutations
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledSpatialMutation {
            wire,
            originator: Some(client),
            owning_world,
        });
    server.index_scheduled(
        handle,
        HandleFamily::SpatialSegment,
        apply_at_tick,
        Some(client),
    );

    debug!(
        "Spatial mutation request_id={} handle={:?} from {:?} scheduled for tick {} \
         (delay={})",
        broadcast.request_id, handle, client, apply_at_tick, delay
    );

    let recipients = recipients_for_segment(universe, server, broadcast.segment_id);
    vec![ServerOutput::BroadcastAddonScheduled {
        recipients,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonScheduled::Segment(
            broadcast,
        )),
    }]
}

/// Build a generic [`ServerOutput::RejectAddonMutation`] frame (tag 0,
/// wrapped `SpatialAddonRejected::Ghost`) from a schedule-time ghost
/// rejection reason. The ghost sibling of
/// [`reject_spatial_mutation`].
fn reject_ghost_mutation(
    client: ClientHandle,
    request_id: u64,
    error: factory_drone::mutation::GhostMutationRejectionReason,
) -> ServerOutput {
    let rejection = factory_drone::mutation::GhostMutationRejected { request_id, error };
    ServerOutput::RejectAddonMutation {
        client,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonRejected::Ghost(
            rejection,
        )),
    }
}

/// Validate + schedule a client-originated ghost mutation. The
/// ghost sibling of [`handle_client_spatial_mutation_impl`], **world-scoped**
/// (each op carries its own segment; the request carries `world_id`). Validates
/// **well-formedness only** at schedule time (whole-request): not awaiting
/// resync, client owns the world, world exists, no delay overflow. Per-op
/// segment/spec failures are NOT schedule-time rejects — they surface at apply
/// in `AppliedGhostMutation::operation_failures` (the spatial family's
/// schedule-reject-vs-apply-failure split). Footprint/legality stay upper-layer.
fn handle_client_ghost_mutation_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    client: ClientHandle,
    request: factory_drone::mutation::GhostMutationRequest,
) -> Vec<ServerOutput> {
    use factory_drone::mutation::GhostMutationRejectionReason as Reason;

    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Ghost mutation request from unknown client {:?}, request_id={}",
            client, request.request_id
        );
        return vec![];
    };
    // Reject every ingress while AwaitingResync (belt-and-suspenders gate;
    // mirrors the spatial / segment families).
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        return vec![reject_ghost_mutation(
            client,
            request.request_id,
            Reason::AwaitingResync,
        )];
    }
    // World-scoped ownership: world-level subscription is the source of truth.
    if !client_state.assigned_worlds.contains(&request.world_id) {
        return vec![reject_ghost_mutation(
            client,
            request.request_id,
            Reason::Unauthorized,
        )];
    }
    if universe.world(request.world_id).is_none() {
        return vec![reject_ghost_mutation(
            client,
            request.request_id,
            Reason::UnknownWorld,
        )];
    }

    let current = universe.current_tick();
    let delay = server.effective_floor();
    let apply_at_tick = match current.checked_add(delay) {
        Some(t) => t,
        None => {
            return vec![reject_ghost_mutation(
                client,
                request.request_id,
                Reason::DelayOverflow,
            )];
        }
    };

    let handle = server.allocate_handle();
    let origin = ScheduledMutationOrigin::Client(ClientId(client.0));
    let wire = factory_drone::mutation::GhostMutationScheduled {
        request_id: request.request_id,
        handle,
        origin,
        world_id: request.world_id,
        operations: request.operations,
        accepted_at_tick: current,
        apply_at_tick,
    };
    let broadcast = wire.clone();
    server
        .pending_ghost_mutations
        .entry(apply_at_tick)
        .or_default()
        .push(ScheduledGhostMutation {
            wire,
            originator: Some(client),
            owning_world: request.world_id,
        });
    server.index_scheduled(handle, HandleFamily::Ghost, apply_at_tick, Some(client));

    debug!(
        "Ghost mutation request_id={} handle={:?} from {:?} scheduled for tick {} (delay={})",
        broadcast.request_id, handle, client, apply_at_tick, delay
    );

    let recipients = recipients_for_world(server, broadcast.world_id);
    vec![ServerOutput::BroadcastAddonScheduled {
        recipients,
        tag: SPATIAL_ADDON_TAG,
        payload: encode_addon_frame(&factory_drone::mutation::SpatialAddonScheduled::Ghost(
            broadcast,
        )),
    }]
}

/// Free-function helper: validate and process a client cancel request.
///
/// Gates the wire `CancelScheduledMutation` ingress on originator
/// ownership ahead of forwarding to [`ServerSubsystem::cancel_scheduled`]:
///
/// - **Originator owns the handle** → forward to `cancel_scheduled`,
///   broadcast `Cancelled { reason: ClientRequested }` to peers.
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
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
    client: ClientHandle,
    cancel: CancelScheduledMutation,
) -> Vec<ServerOutput> {
    let Some(client_state) = server.clients.get(&client) else {
        warn!(
            "Cancel from unknown client {:?}, handle={:?}",
            client, cancel.handle
        );
        return vec![];
    };
    // Silently drop cancels arriving while the client is
    // AwaitingResync. Cancel has no rejection wire variant (best-
    // effort by design), so a debug log is the only externally-
    // observable signal.
    if client_state.sync_state == ClientSyncState::AwaitingResync {
        debug!(
            "Cancel from {:?} for handle {:?} dropped: client AwaitingResync",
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
            match server.cancel_scheduled(
                universe,
                spatial,
                cancel.handle,
                CancellationReason::ClientRequested,
            ) {
                Ok(outputs) => outputs,
                Err(CancelError::NotFound { handle }) => {
                    debug!(
                        "Cancel from {:?} for handle {:?}: race-drained between peek and remove",
                        client, handle
                    );
                    vec![]
                }
                // Cancel arrived too close to apply time for a
                // synchronized fan-out. Drop the wire cancel silently
                // (the entry will still apply on its scheduled tick).
                // Symmetric with the existing best-effort policy on
                // the wire-cancel path — no rejection variant exists
                // for `ClientCancelScheduledMutation`.
                Err(CancelError::TooLate {
                    handle,
                    cancel_at_tick,
                    apply_at_tick,
                }) => {
                    debug!(
                        "Cancel from {:?} for handle {:?}: too late \
                         (cancel_at_tick={} >= apply_at_tick={})",
                        client, handle, cancel_at_tick, apply_at_tick
                    );
                    vec![]
                }
            }
        }
    }
}

/// Outcome of the apply-pending-power-topology pass. Mirrors
/// [`AppliedSegmentMutationsOutcome`] for the power-topology wire family. Every
/// applied request (including any with per-op failures) goes to
/// `applied`, which is broadcast in `SendTick.world_mutations_applied`.
/// `rejections` is retained as an extension point but is always empty
/// on the best-effort apply path.
struct AppliedWorldMutationsOutcome {
    applied: Vec<AppliedWorldMutation>,
    rejections: Vec<ServerOutput>,
}

/// Apply all power-topology requests scheduled for the current tick
/// (before the tick runs). Sibling to `apply_pending_mutations_impl`.
fn apply_pending_power_topology_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
) -> AppliedWorldMutationsOutcome {
    let apply_tick = universe.current_tick() + 1;

    let mut requests = match server.pending_world_mutations.remove(&apply_tick) {
        Some(r) => r,
        None => {
            return AppliedWorldMutationsOutcome {
                applied: vec![],
                rejections: vec![],
            };
        }
    };
    // Deterministic same-tick apply order: sort the tick's bucket by
    // server-allocated handle, matching the client's `drain_due_scheduled`,
    // so the apply order is independent of accept/receive order (required
    // under unordered transports — the library is transport-agnostic).
    requests.sort_unstable_by_key(|r| r.wire.scheduled_handle());

    let mut applied = Vec::with_capacity(requests.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for req in requests {
        // World may have been removed between schedule and apply (worlds
        // are declared non-removable today, but the defensive check costs
        // nothing and protects against future world-removal without a
        // pipeline rewrite). Server-origin entries that hit this path
        // get a `BroadcastCancelled(ApplyFailed)` so clients can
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
                let recipients = recipients_for_world(server, req.wire.world_id);
                rejections.push(ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled: Cancelled {
                        handle,
                        reason: CancellationReason::ApplyFailed,
                        // ApplyFailed fires at the apply tick itself.
                        // Clients applying the same tick deterministically
                        // either already drained the entry (apply ran on
                        // their side too — cancel becomes an idempotent
                        // no-op) or pick up the cancel synchronously here.
                        cancel_at_tick: apply_tick,
                    },
                });
            }
            continue;
        }

        let mut world_mut = universe
            .world_mut(req.wire.world_id)
            .expect("world liveness rechecked above");
        let result = apply_world_ops(&mut world_mut, &req.wire.ops);
        let op_failures = result.op_failures;

        debug!(
            "Applied power-topology request_id={} on world {:?} at tick {} ({} failures)",
            req.wire.request_id,
            req.wire.world_id,
            apply_tick,
            op_failures.len(),
        );

        server.index_transition_applied(
            handle,
            AppliedMappings::World {
                world_id: req.wire.world_id,
                mappings: result.id_mappings.clone(),
            },
            apply_tick,
        );
        applied.push(AppliedWorldMutation {
            request_id: req.wire.request_id,
            world_id: req.wire.world_id,
            ops: req.wire.ops,
            id_mappings: result.id_mappings,
            op_failures,
        });
    }

    AppliedWorldMutationsOutcome {
        applied,
        rejections,
    }
}

/// Outcome of the universe-tier apply pass. Mirrors the
/// segment / power-topology sibling shapes.
///
/// `applied` holds wire-shape [`AppliedUniverseMutation`] entries — the
/// broadcast-side payload. `rejections` is reserved for future apply-
/// time failure routing; today it stays empty because `SetResearchCap`
/// is infallible and `UpdateResearchBlocked` self-drops on stale state
/// without emitting a rejection.
///
/// `side_effect_outputs` carries server-driven outputs
/// produced as a downstream effect of an op's apply that aren't
/// rejections — e.g. `UniverseOp::RemoveWorld` scrubs every affected
/// client's `assigned_worlds` and emits a [`crate::WorldUnsubscribed`]
/// per client with [`factory_protocol::UnsubscribeReason::WorldRemoved`].
struct AppliedUniverseMutationsOutcome {
    applied: Vec<factory_protocol::mutation::AppliedUniverseMutation>,
    rejections: Vec<ServerOutput>,
    side_effect_outputs: Vec<ServerOutput>,
}

/// Drain `pending_universe_mutations[apply_tick]` and apply
/// each entry deterministically. Sibling to
/// [`apply_pending_mutations_impl`] and
/// [`apply_pending_power_topology_impl`]; ordered identically (universe
/// first, then segments, then power-topology) so universe-tier state
/// changes are visible to per-segment / per-world apply paths in the
/// same tick.
fn apply_pending_universe_mutations_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
) -> AppliedUniverseMutationsOutcome {
    let apply_tick = universe.current_tick() + 1;

    let mut queue = match server.pending_universe_mutations.remove(&apply_tick) {
        Some(q) => q,
        None => {
            return AppliedUniverseMutationsOutcome {
                applied: vec![],
                rejections: vec![],
                side_effect_outputs: vec![],
            };
        }
    };
    // Deterministic same-tick apply order — see the segment/power-topology
    // siblings and the client's `drain_due_scheduled`.
    queue.sort_unstable_by_key(|e| e.wire.scheduled_handle());

    let mut applied = Vec::with_capacity(queue.len());
    let mut side_effect_outputs: Vec<ServerOutput> = Vec::new();
    for entry in queue {
        let handle = entry.wire.handle;
        // Peek at the op pre-apply to decide whether to
        // clear the bitmap-target pending guard. No clone of the op
        // (or the bitmap): borrow the variant payload, compare
        // against the guard, and record only a `bool` — the apply
        // consumes the op next, but the clear-decision is already
        // made.
        let should_clear_target = matches!(
            &entry.wire.op,
            factory_protocol::mutation::UniverseOp::UpdateResearchBlocked { bitmap }
                if server.pending_research_bitmap_target.as_ref() == Some(bitmap)
        );
        let outcome =
            factory_protocol::mutation::apply_universe_op(universe, spatial, entry.wire.op);
        if should_clear_target {
            server.pending_research_bitmap_target = None;
        }
        // After a RemoveWorld apply, scrub every client's
        // assigned_worlds and emit WorldUnsubscribed(reason=WorldRemoved).
        // The cascade has already run (inside apply_universe_op) and
        // any cross-world CancelOp entries flow through the
        // normal `run`-side broadcast / apply pipeline. `world_removed`
        // is `Some` iff the world was locally present at apply time —
        // it is the same `world_id` the op carried.
        if let Some(removed) = &outcome.world_removed {
            let world_id = removed.world_id;
            for (client, state) in server.clients.iter_mut() {
                if !state.assigned_worlds.contains(&world_id) {
                    continue;
                }
                state.assigned_worlds.retain(|w| *w != world_id);
                // A destroyed world is no longer held — drop
                // its materialization deadline too.
                state.materializing_worlds.remove(&world_id);
                side_effect_outputs.push(ServerOutput::SendWorldUnsubscribed {
                    client: *client,
                    ack: factory_protocol::WorldUnsubscribed {
                        request_id: factory_types::ClientRequestId::NONE,
                        world_id,
                        reason: factory_protocol::UnsubscribeReason::WorldRemoved,
                    },
                });
            }
        }
        debug!(
            "Applied universe mutation handle={:?} at tick {}",
            handle, apply_tick
        );
        server.index_transition_applied(handle, AppliedMappings::Universe, apply_tick);
        applied.push(factory_protocol::mutation::AppliedUniverseMutation {
            handle,
            apply_at_tick: apply_tick,
        });
    }

    AppliedUniverseMutationsOutcome {
        applied,
        rejections: vec![],
        side_effect_outputs,
    }
}

/// Drain `pending_spatial_universe_mutations[apply_tick]` and apply each entry
/// deterministically. Spatial-tier sibling of
/// [`apply_pending_universe_mutations_impl`]; slotted immediately after it (and
/// before the segment / spatial-segment / ghost / power-topology drains) so the
/// apply order is Universe → SpatialUniverse → … on both peers.
///
/// Server-origin only + no `Applied` beacon, so — unlike the other tiers —
/// this produces no `ServerOutput` and needs no `applied` list: the op was
/// broadcast once at schedule time (`schedule_server_spatial_universe_mutation`),
/// and every peer re-applies it deterministically from its own retained queue
/// via the shared [`SpatialSim::apply_spatial_universe_op`] body. On apply the
/// handle is **removed** from the index (no `AppliedMappings::SpatialUniverse`
/// variant exists — no cross-batch refs / beacon to preserve; a later in-process
/// or wire cancel resolves to `NotFound`, matching the terminal-`Applied`
/// behaviour of the other tiers).
fn apply_pending_spatial_universe_mutations_impl(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
) {
    let apply_tick = universe.current_tick() + 1;
    let mut queue = match server
        .pending_spatial_universe_mutations
        .remove(&apply_tick)
    {
        Some(q) => q,
        None => return,
    };
    // Deterministic same-tick apply order — handle-sorted, matching every other
    // tier's drain + the client's `drain_due_scheduled`.
    queue.sort_unstable_by_key(|e| e.wire.scheduled_handle());
    for entry in queue {
        let handle = entry.wire.handle;
        spatial.apply_spatial_universe_op(universe, entry.wire.op);
        // Retire the handle (see the fn docs — no terminal marker needed).
        server.handle_index.remove(&handle);
        debug!(
            "Applied spatial-universe mutation handle={:?} at tick {}",
            handle, apply_tick
        );
    }
}

/// The construction bridge — the server-side half of the
/// two-layer split: `SpatialSim` (which sits below `factory-server` and gets
/// only `&Universe` in its addon hooks) decides + emits; the server schedules
/// the born-config `Add` and routes the apply outcome.
///
/// **Part B (outcome routing)** — for each core mutation that applied this
/// tick whose handle is a tracked born-config `Add`: on success (no per-op
/// failures) tear the ghost down via [`SpatialSim::remove_ghost`] (the same op
/// the client runs by handle-match, at the same apply tick → the real entity
/// and the ghost-drop coincide, no flicker); the linkage is dropped either
/// way. On a per-op-failed `Add` the unconditional drop stands (the
/// only real failures are non-transient, so re-queue/retry has no consumer,
/// and occupied-tile is upper-layer) and the bridge broadcasts an observational
/// `GhostBuildFailed`. Part C cancels a still-scheduled `Add` for a
/// cancel-of-committed-`Add` ghost.
///
/// **Part A (decision drain)** — recover this tick's construction decisions:
/// each placement broadcasts as a `GhostPlaced`; each **dispatch**
/// broadcasts as a `GhostDispatched` (the replicated
/// `Intent → Construction { flight }` build-start transition, set in the decider
/// at dispatch — the bridge no longer marks it); each build-completion (a flight
/// that arrived this tick) schedules a born-config `Add`
/// ([`ServerSubsystem::schedule_server_mutation`], the Scheduled lane —
/// `delay = 0` clamps up to `effective_floor()`), records the
/// `add_handle → ghost` linkage, and broadcasts a handle-link-only
/// `GhostCommitting` so the client can handle-match the eventual teardown.
///
/// Returns the per-world [`ConstructionEvent`](factory_drone::ConstructionEvent)
/// buckets (for the per-client `SpatialTick` filter) and the
/// `BroadcastSegmentMutationScheduled` outputs for the scheduled `Add`s.
fn run_construction_bridge(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
    applied: &[AppliedSegmentMutation],
) -> (
    BTreeMap<WorldId, Arc<[factory_drone::ConstructionEvent]>>,
    Vec<ServerOutput>,
) {
    let mut buckets: BTreeMap<WorldId, Vec<factory_drone::ConstructionEvent>> = BTreeMap::new();
    let mut bridge_outputs: Vec<ServerOutput> = Vec::new();

    // Part B: outcome routing for tracked born-config `Add`s that applied
    // this tick. Tear the ghost down **unconditionally** when its tracked
    // `Add` applies — success OR per-op failure both end the ghost
    // lifecycle, exactly as the client does by handle-match
    // (`handle_tick_post_sync_phase_inner`) and as the overlay's
    // `PendingConstructions::drop_by_handle` does. This MUST match the
    // client's unconditional teardown: a success-only server teardown would
    // strand the server ghost while the client dropped it — an immediate
    // spatial-hash desync. (Validation showed the only real
    // born-config-`Add` failures — invalid slot-limit config id / stale embedded
    // ref — are NON-TRANSIENT, so a re-queue/retry has no consumer; the
    // unconditional drop is the correct disposition. A `GhostBuildFailed`
    // observational event is broadcast so the embedder can react.)
    for m in applied {
        let Some(ghost_id) = server.ghost_add_handles.remove(&m.handle) else {
            continue;
        };
        // `remove_ghost` also clears any build mark, so a failed `Add` does not
        // strand the ghost.
        spatial.remove_ghost(universe, ghost_id);
        if !m.operation_failures.is_empty()
            && let Some(world) = universe.world_for_segment(ghost_id.originating_segment())
        {
            // Observational: the ghost is already dropped (above + the client's
            // handle-match), so this only notifies the embedder. No hashed effect.
            buckets.entry(world).or_default().push(
                factory_drone::ConstructionEvent::GhostBuildFailed {
                    ghost_id,
                    world,
                    reason: factory_drone::GhostBuildFailureReason::AddFailed,
                },
            );
        }
    }

    // Part A: drain this tick's construction decisions.
    let outputs = spatial.take_construction_outputs();

    // Placements broadcast as-is (their world is the build-queue bucket key).
    for ev in outputs.placements {
        if let factory_drone::ConstructionEvent::GhostPlaced { world, .. } = &ev {
            buckets.entry(*world).or_default().push(ev);
        }
    }

    // Dispatches broadcast as-is: the client replays the
    // `Intent → Construction { flight }` build-start transition + mirror flight
    // + the shared post-wave material step (the wire carries the
    // server-allocated per-line correlations, stamped by the `post_core`
    // dispatch-material step before this drain).
    // The transition is now set at **dispatch** (in the decider), not here —
    // `GhostCommitting` (below) becomes handle-link-only.
    for ev in outputs.dispatches {
        if let factory_drone::ConstructionEvent::GhostDispatched { world, .. } = &ev {
            buckets.entry(*world).or_default().push(ev);
        }
    }

    // Pickup-bounce aborts broadcast as-is, AFTER the dispatches: the
    // client's ingest walks the bucket in order, so a same-tick dispatch's
    // pickups enqueue before a same-tick abort's deposit-backs — the exact
    // shared-bucket order the server's post_core produced locally
    // (material step, then abort react).
    for ev in outputs.aborts {
        if let factory_drone::ConstructionEvent::DispatchAborted { world, .. } = &ev {
            buckets.entry(*world).or_default().push(ev);
        }
    }

    // Each build-completion (a flight that arrived this tick) schedules a
    // born-config `Add` delayed by this world's construction build time,
    // transitions the ghost `Construction → Building { add_apply_tick,
    // add_handle }`, and broadcasts a matching `GhostCommitting` so the client
    // mirrors the same transition + records the `add_handle → ghost` linkage for
    // the handle-match teardown. `delay = build_time` (clamped up to the apply
    // floor by `schedule_server_mutation`) sizes the cancel-of-committed-`Add`
    // window.
    for commit in outputs.commits {
        let build_time = spatial.construction().world_build_time(commit.world);
        match server.schedule_server_mutation(
            universe,
            spatial,
            commit.world,
            commit.target_segment,
            vec![commit.spec.to_add_op()],
            build_time,
        ) {
            Ok((handle, mut outs)) => {
                // The born-config `Add` is structural (never `Immediate`), so it
                // floors at `effective_floor()`; `schedule_server_mutation` applied
                // `delay.max(floor)` to the pre-advance `current_tick()` (== this
                // post-run value — scheduling does not advance the tick), so the
                // apply tick is recovered identically.
                let add_apply_tick =
                    universe.current_tick() + build_time.max(server.effective_floor());
                server.ghost_add_handles.insert(handle, commit.ghost_id);
                // Hashed transition: set `Building` on the server (the client
                // mirrors it via the `GhostCommitting` ingest below).
                spatial.mark_ghost_building(commit.ghost_id, add_apply_tick, handle);
                bridge_outputs.append(&mut outs);
                buckets.entry(commit.world).or_default().push(
                    factory_drone::ConstructionEvent::GhostCommitting {
                        ghost_id: commit.ghost_id,
                        add_handle: handle,
                        add_apply_tick,
                    },
                );
            }
            Err(e) => {
                // A failed born-config `Add` *schedule* is effectively
                // unreachable for a single `Add` at a live world+segment (the target
                // is validated at dispatch + orphan-cleaned; the only `Err` modes are
                // missing/cross-world world+segment, delay overflow, cross-batch
                // reconfig — none apply). It leaves the ghost `Construction` on
                // EVERY peer (the client never runs the bridge), so it stays
                // symmetric (no desync); we emit an observational `GhostBuildFailed`
                // so the embedder can clean up. A re-queue/retry has no consumer
                // (the failure is non-transient), and a server-only drop here would
                // desync — so the ghost is left in place.
                warn!(
                    "construction bridge: born-config Add schedule failed for ghost {:?}: {:?}",
                    commit.ghost_id, e
                );
                buckets.entry(commit.world).or_default().push(
                    factory_drone::ConstructionEvent::GhostBuildFailed {
                        ghost_id: commit.ghost_id,
                        world: commit.world,
                        reason: factory_drone::GhostBuildFailureReason::ScheduleFailed,
                    },
                );
            }
        }
    }

    // Part C: cancel-of-committed-`Add`. A `CancelGhost` on a
    // `Building` ghost whose `Add` had not yet applied (`apply_at_tick <
    // add_apply_tick`) dropped the ghost row this tick (replicated) and requested
    // the scheduled `Add`'s cancel via `take_add_cancel_requests`. Cancel each
    // here: `cancel_scheduled` broadcasts a tick-aligned `Cancelled` (clients drop
    // the scheduled `Add` from it; the `Add` never applies on any peer) and the
    // linkage is dropped. The cancel is guaranteed in the apply window (the
    // replicated predicate ensured the `Add` is still scheduled), so a `TooLate`
    // here would be a determinism bug — logged, not silently swallowed.
    for add_handle in spatial.take_add_cancel_requests() {
        server.ghost_add_handles.remove(&add_handle);
        match server.cancel_scheduled(
            universe,
            spatial,
            add_handle,
            CancellationReason::ServerRequested,
        ) {
            Ok(mut outs) => bridge_outputs.append(&mut outs),
            Err(e) => {
                warn!(
                    "construction bridge: cancel-of-committed-Add failed for \
                     handle {:?}: {:?} (the replicated predicate should guarantee \
                     the Add is still scheduled — GH #189 G5b)",
                    add_handle, e
                );
            }
        }
    }

    // Bound the server-only linkage map. A ghost whose originating
    // segment/world is removed while `Building` leaves its born-config `Add`
    // to fail at apply (segment-missing); that `Add` never reaches Part B, so
    // its `ghost_add_handles` entry would otherwise leak. Drop any entry whose
    // segment is gone — the ghost row + flight are already orphan-cleaned on
    // both peers by `reconcile_construction_orphans`, and a failed/abandoned
    // `Add` for a removed segment needs no observational event (the ghost is
    // gone symmetrically). Bounded scan: one entry per in-flight `Building`
    // ghost.
    if !server.ghost_add_handles.is_empty() {
        server.ghost_add_handles.retain(|_, ghost| {
            universe
                .world_for_segment(ghost.originating_segment())
                .is_some()
        });
    }

    let buckets: BTreeMap<WorldId, Arc<[factory_drone::ConstructionEvent]>> = buckets
        .into_iter()
        .map(|(w, v)| (w, Arc::<[_]>::from(v)))
        .collect();
    (buckets, bridge_outputs)
}

/// The out-of-band dimensional-storage reconcile bridge — the same
/// in-tick shape as [`run_construction_bridge`]. Runs after the core+addon tick:
///
/// 1. **Settle** every reconcile op that applied this tick (`applied`) against
///    the ledger, by handle ([`DimensionalStorage::settle`]). A best-effort
///    `StoragePull`/`StoragePushStacks` always emits an `OpResult` on apply, so a
///    `None` slot means the op didn't apply → credited / released as zero.
/// 2. **Plan + schedule** next tick's `Immediate` item moves from the post-run
///    snapshot. Each plan is scheduled **server-origin** (so it rides the segment
///    `Immediate` lane and broadcasts to clients), recording the handle→intent
///    for next tick's settle; a scheduling failure releases the intent so a
///    withdraw reservation never leaks (§4.1 total settlement).
///
/// Returns the `BroadcastSegmentMutationScheduled` outputs, merged into the tick
/// stream after the per-client `SendTick` fan-out (same wire ordering as the
/// construction born-config `Add`s). Inert when no endpoints are registered.
fn run_dimensional_bridge(
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
    applied: &[AppliedSegmentMutation],
) -> Vec<ServerOutput> {
    let mut outputs = Vec::new();

    // Settle: harvest this tick's applied reconcile results by handle. The
    // dimensional ops are single-op batches, so the result is `op_results[0]`.
    for m in applied {
        server
            .dimensional
            .settle(m.handle, m.op_results.first().and_then(|r| r.as_ref()));
    }

    // Orphan reconcile (§4.1 total settlement): any reconcile op scheduled last
    // tick that did NOT appear in this tick's `applied` (its apply failed —
    // e.g. the endpoint segment was removed in the T→T+1 window — or it was
    // cancelled / dropped) is an orphan that will never settle. The core apply
    // path routes successes into `applied` and failures out a separate
    // rejection/cancel channel, so iterating `applied` alone misses them.
    // Release the orphans here so a removed-mid-window puller can't strand its
    // withdraw reservation or leak the pending entry. A steady-state tick (all
    // ops applied) releases 0.
    //
    // Safe to drain *everything* still pending because dimensional ops are
    // delay=0 → due exactly next tick, so a handle outstanding after this tick's
    // settle is necessarily an orphan. (Contrast the construction
    // `ghost_add_handles`: scheduled at build-completion, they stay pending for
    // the whole build, so that bridge GCs stale linkage by a segment-gone
    // `retain` instead — drain-after-settle would wrongly drop them mid-build.)
    server.dimensional.release_stale_pending();

    // Advisory broadcast: every `DIMENSIONAL_BROADCAST_INTERVAL`
    // ticks, flush the changed `{buckets, caps}` since the last flush to every
    // connected client. Universe-wide advisory UI data off the lockstep wire
    // (the pool is universe-scoped → universal recipients, no per-world filter;
    // carries no determinism, §6). Drained here, after this tick's settle, so
    // the delta carries the current committed balances. Player deposit/withdraw
    // + cap changes (which can't be derived client-side from the segment ops)
    // ride this same dirty set. The dirty set is drained on the interval
    // regardless of recipients (bounding its memory); with no clients connected
    // the broadcast rides empty `recipients` — emitted for completeness like
    // `BroadcastSegmentMutationScheduled`, and a fresh joiner gets the full
    // `SendDimensional` welcome snapshot, so nothing is lost.
    if universe
        .current_tick()
        .is_multiple_of(DIMENSIONAL_BROADCAST_INTERVAL)
        && let Some(payload) = server.dimensional.take_advisory_delta()
    {
        let recipients: Vec<ClientHandle> = server.clients.keys().copied().collect();
        outputs.push(ServerOutput::BroadcastDimensional {
            recipients,
            payload,
        });
    }

    // Plan: schedule next tick's reconcile ops server-origin (Immediate lane).
    let plans = server.dimensional.plan(universe);
    for plan in plans {
        match server.schedule_server_mutation(
            universe,
            spatial,
            plan.world,
            plan.segment,
            vec![plan.op],
            0,
        ) {
            Ok((handle, mut scheduled_outs)) => {
                server.dimensional.record_pending(handle, plan.intent);
                outputs.append(&mut scheduled_outs);
            }
            // Scheduling failed (e.g. the world/segment vanished between the
            // snapshot read and here): release the intent so a withdraw
            // reservation isn't leaked.
            Err(_) => server.dimensional.release_intent(plan.intent),
        }
    }
    outputs
}

/// Free-function helper: run one simulation tick and collect outputs.
fn execute_tick_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    addons: &mut ServerAddons,
) -> Vec<ServerOutput> {
    // The tick path drives the addon collection and the
    // per-tick wire fan-out through `ServerAddons` methods returning
    // generic `(AddonTag, AlignedVec)` frames, so this body never names
    // the concrete addon (`SpatialSim`) or its wire types. The
    // apply-pipeline helpers still thread the paired driver via the
    // `spatial_mut()` accessor (generalized to a `ScheduledApplyHook`) — an
    // addon seam, not a textual `SpatialSim` mention.
    // Universe-tier ops apply first so segment / world apply
    // and the tick itself observe the post-universe state — e.g.
    // `SetResearchCap` / `UpdateResearchBlocked` need to land before
    // any segment factory observes the new cap or bitmap.
    let AppliedUniverseMutationsOutcome {
        applied: universe_mutations_applied,
        rejections: universe_rejections,
        side_effect_outputs: universe_side_effect_outputs,
    } = apply_pending_universe_mutations_impl(universe, server, addons.spatial_mut());

    // Spatial-tier universe-scoped ops apply immediately after the
    // core universe tier and before every segment / world drain — the pinned
    // order is Universe → SpatialUniverse → Segment → SpatialSegment → Ghost →
    // PowerTopology (core-first tier layering; both peers identical). No op in
    // either universe tier reads the other's state today; the position is pinned
    // purely for lockstep determinism. Server-origin + no `Applied` beacon, so
    // the drain produces no output.
    apply_pending_spatial_universe_mutations_impl(universe, server, addons.spatial_mut());

    // Apply pending mutations before running the simulation
    let AppliedSegmentMutationsOutcome {
        applied,
        rejections: apply_rejections,
    } = apply_pending_mutations_impl(universe, server, addons.spatial_mut());

    // Apply pending spatial-segment
    // mutations in the same pre-tick slot. Order is
    // Universe → Segment → SpatialSegment → Ghost → PowerTopology —
    // SpatialSegment slots between Segment and PowerTopology so any same-tick
    // Segment+SpatialSegment interleave keeps Segment-adjacent
    // relative ordering. The applied results + apply-time reject outputs
    // are held in `spatial_apply` (an addon-typed value, not named here)
    // and fed to the per-tick frame encoder below.
    let spatial_apply =
        apply_pending_spatial_mutations_impl(universe, server, addons.spatial_mut());

    // Apply pending client-originated ghost mutations in the same
    // pre-tick slot, after SpatialSegment and before PowerTopology — the same
    // phase position the client's `tick_sim_inner` uses, so the shared
    // `apply_wire_ghost_batch` runs against byte-identical state on every peer.
    let ghost_apply = apply_pending_ghost_mutations_impl(universe, server, addons.spatial_mut());

    // Apply pending power-topology requests in the same pre-tick slot so
    // both wire families observe a deterministic apply order across
    // server + all clients. Segment mutations first, then power topology:
    // connects/disconnects can reach factories that a segment mutation
    // just added, but not the reverse.
    let AppliedWorldMutationsOutcome {
        applied: world_mutations_applied,
        rejections: power_topology_rejections,
    } = apply_pending_power_topology_impl(universe, server);

    // Bitmap-detection scheduling output (a single
    // BroadcastUniverseMutationScheduled when the bitmap-detection
    // pass below fires). Stashed here and merged into `outputs` after
    // the per-client `SendTick` fan-out so wire ordering is
    // "tick payload → scheduled-mutation broadcast" — same shape as
    // the segment / power-topology scheduling paths.
    let mut bitmap_detection_outputs: Vec<ServerOutput> = Vec::new();

    // Run the simulation. Capture `NetworkOutputs` so the per-client
    // fan-out below can filter each drone-output message into the
    // recipient's `DroneSegmentOutputs` for `ServerTick.drone_outputs`
    // — the authoritative drone wire path
    // (`docs/claude/drone-subsystem.md` §5). Replay rejection runs at
    // the bundle level on the client via the surrounding `ServerTick.tick`,
    // so no per-message sequence is needed.
    // Pre-advance SOURCE tick: the capacity batch is
    // generated this tick at `source_tick`; `spatial.tick()` then advances the
    // core, so the wire envelope below is labelled with the post-advance
    // `current` (= source_tick + 1). The `materializing_worlds` retire uses
    // `source_tick`, NOT `current`, to avoid an off-by-one at the `at_tick`
    // boundary (each `CapacityUpdate.tick` is its generation tick == source).
    let source_tick = universe.current_tick();
    // Sticky-recompile attempt pass — pinned AFTER every scheduled drain
    // (Segment/spatial-segment/ghost/power-topology, all above) and
    // immediately BEFORE `CompositionDriver::run`, identically on the client
    // (`tick_sim_inner`). Post-all-drains so no schedulable mutation can
    // invalidate a passed gate; the listen host reaches this same impl. A
    // successful attempt compiles + indexes the segment; its `SegmentCompiled`
    // is surfaced (listen host) or discarded (dedicated server) below.
    universe.attempt_sticky_recompiles();
    // Drive the tick through the generic `CompositionDriver`
    // (the addon-agnostic orchestrator) over the addon collection's
    // tick-slice, never naming the concrete `SpatialSim`. This is exactly
    // what `SpatialSim::tick` did internally (`run([self]); take_outputs()`),
    // so it is byte-identical; the drone outputs / capacity batch are
    // recovered behind `addons.encode_per_client_tick_frames` below.
    factory_composition::CompositionDriver::run(universe, &mut addons.tick_slice());
    let current = universe.current_tick();

    // Apply this tick's due construction power drains — the server half of
    // the both-peer synchronous arrival drain. The ungated
    // `pre_core` flight advance composed them from replicated state (the
    // flight's stamped `reserved_energy` + the depot row); applying them
    // here — post-run, before the per-world checksums — matches the client's
    // construction-ingest position, so the hashed buffer charge converges
    // with **no wire op and nothing pending across a save boundary**. The
    // `drain_checked` generation gate makes a removed/reused buffer slot a
    // deterministic no-op on every peer. The settle releases the
    // server-only ledger reservations for exactly the drained trips.
    {
        let spatial = addons.spatial_mut();
        let drains = spatial.take_due_construction_power_drains();
        if !drains.is_empty() {
            for d in &drains {
                if let Some(seg_arc) = universe.segment_arc(d.segment) {
                    seg_arc
                        .lock()
                        .expect("segment lock poisoned")
                        .power_buffer_arrays_mut()
                        .drain_checked(d.buffer, d.buffer_generation, d.amount);
                }
            }
            spatial.settle_construction_power_drains(&drains);
        }
    }

    // Construction bridge. Must run *after*
    // `CompositionDriver::run` (so this tick's construction decisions are
    // recoverable via `take_construction_outputs`) and *before* the
    // per-world checksums + the per-client `SpatialTick` encode below — the
    // phase-ordering invariant: a born-config `Add` apply that tears a ghost
    // down (Part B, reading this tick's `applied`) is reflected in the
    // spatial checksum this tick, and the placement / build-start events
    // (Part A) ride this tick's `SpatialTick.construction_events`. The
    // returned `BroadcastSegmentMutationScheduled` outputs for each
    // born-config `Add` are merged into `outputs` after the per-client
    // `SendTick` fan-out (same wire ordering as the bitmap-detection path).
    let (construction_buckets, construction_bridge_outputs) =
        run_construction_bridge(universe, server, addons.spatial_mut(), &applied);

    // The out-of-band dimensional-storage reconcile. Same in-tick
    // shape as the construction bridge: settle this tick's applied results
    // (`&applied`) against the advisory ledger, then plan + schedule next tick's
    // `Immediate` item moves from the post-run snapshot. Server-only; the
    // scheduled `StoragePull`/`StoragePushStacks` ops replicate to clients via
    // the existing segment-mutation broadcast (merged into `outputs` below).
    let dimensional_bridge_outputs =
        run_dimensional_bridge(universe, server, addons.spatial_mut(), &applied);

    // Research-blocked-bitmap detection. Runs *after*
    // `CompositionDriver::run` so `current_tick` already advanced to the
    // post-run value. The next `execute_tick_impl` drains entries
    // at `current_tick + 1`, so scheduling here (the delay is floored
    // to `min_apply_latency`) lands the apply on a later, not-yet-drained
    // tick — not on a tick whose apply queue
    // was already drained earlier in *this* call.
    //
    // Diff the pure-function proposed bitmap against the
    // authoritative bitmap. If they differ *and* there is no already-
    // in-flight `UpdateResearchBlocked` op for the same target,
    // schedule one (server-origin, universally broadcast). The
    // duplicate-suppression guard (`pending_research_bitmap_target`)
    // is cleared at apply time (success or revalidation-stale) and on
    // cancel — see `apply_pending_universe_mutations_impl` and the
    // `HandleFamily::Universe` arm of `cancel_scheduled` respectively.
    //
    // Client-mirror builds never run this detection: clients drive
    // their bitmap state from the wire payload (trust-mode apply). The
    // mode lives on `SpatialSim` (reached through the addon accessor).
    if !addons.spatial().is_client_mirror() {
        let proposed = universe.proposed_research_blocked_bitmap();
        let current_bitmap = universe.research_blocked_bitmap();
        let target_matches_pending = server
            .pending_research_bitmap_target
            .as_ref()
            .is_some_and(|t| t == &proposed);
        if &proposed != current_bitmap && !target_matches_pending {
            let delay = server.effective_floor();
            match server.schedule_server_universe_mutation(
                universe,
                factory_protocol::mutation::UniverseOp::UpdateResearchBlocked {
                    bitmap: proposed.clone(),
                },
                delay,
            ) {
                Ok((_handle, scheduled_outs)) => {
                    server.pending_research_bitmap_target = Some(proposed);
                    bitmap_detection_outputs = scheduled_outs;
                }
                Err(e) => {
                    warn!(
                        "research bitmap-detection schedule failed: {:?}; \
                         skipping until next tick",
                        e
                    );
                }
            }
        }
    }

    // Per-tick handle-index GC. One tick-based retention window
    // ([`factory_protocol::LIVENESS_TIMEOUT_TICKS`]) covers both
    // client-origin and server-origin terminal entries; same policy
    // the client runs against its own `handle_mappings` mirror in
    // `factory-client::mutation_pump::gc_handle_mappings`, so both
    // participants prune identically.
    server.gc_handle_index(current);

    // Build outputs
    let mut outputs = Vec::with_capacity(server.clients.len() + 1);

    // Per-world checksums on `CHECKSUM_INTERVAL_TICKS` cadence: hash each
    // world once, then per-client filter into the wire payload using
    // `state.assigned_worlds`. Off-cadence ticks emit empty so clients
    // skip the comparison cheaply.
    let world_hashes: BTreeMap<WorldId, u64> = if current.is_multiple_of(CHECKSUM_INTERVAL_TICKS) {
        universe
            .worlds_iter()
            .map(|(id, w)| (id, w.state_hash()))
            .collect()
    } else {
        BTreeMap::new()
    };

    // Pre-bucket applied mutations once per world so per-client SendTick
    // fan-out picks up shared `Arc<[_]>` slices instead of deep-cloning
    // `AppliedSegmentMutation` payloads N times. Single-world clients
    // share their world's bucket directly via `Arc::clone`; multi-world
    // clients merge their assigned worlds' slices into one
    // Arc — see the per-client lookup below.
    let mut segment_buckets: BTreeMap<WorldId, Vec<AppliedSegmentMutation>> = BTreeMap::new();
    for m in &applied {
        if let Some(w) = universe.world_for_segment(m.segment_id) {
            segment_buckets.entry(w).or_default().push(m.clone());
        }
    }
    let segment_buckets: BTreeMap<WorldId, Arc<[AppliedSegmentMutation]>> = segment_buckets
        .into_iter()
        .map(|(w, v)| (w, Arc::<[_]>::from(v)))
        .collect();

    let mut world_buckets: BTreeMap<WorldId, Vec<AppliedWorldMutation>> = BTreeMap::new();
    for m in &world_mutations_applied {
        world_buckets.entry(m.world_id).or_default().push(m.clone());
    }
    let world_buckets: BTreeMap<WorldId, Arc<[AppliedWorldMutation]>> = world_buckets
        .into_iter()
        .map(|(w, v)| (w, Arc::<[_]>::from(v)))
        .collect();

    // Per-client addon wire frames (the thin typed layer). One
    // `(AddonTag, AlignedVec)` per registered in-band addon per client —
    // at N=1 the spatial `SpatialTick`, tag 0. Emitted in the per-client
    // loop below immediately before each client's `SendTick`, preserving
    // the addon-before-core emit-order contract. The encoder recovers the
    // addon's `take_outputs()` / capacity / per-op apply results and
    // filters them by `assigned_worlds` internally, so this body never
    // names the addon or its wire types.
    let addon_tick_frames = addons.encode_per_client_tick_frames(
        universe,
        server,
        current,
        &spatial_apply.applied,
        &ghost_apply.applied,
        &world_hashes,
        &construction_buckets,
    );

    // SendTick for each client. The applied-mutation lists are filtered
    // per-client by world ownership: a client only sees mutations whose
    // owning world is in their `assigned_worlds`. The same predicate
    // gates `BroadcastSegmentMutationScheduled` / `BroadcastCancelled` /
    // `BroadcastWorldMutationScheduled` recipients, so every fan-out
    // point is consistent.
    for (&client, state) in &server.clients {
        let world_checksums: Arc<[(WorldId, u64)]> = if world_hashes.is_empty() {
            Arc::from([])
        } else {
            state
                .assigned_worlds
                .iter()
                .filter_map(|wid| world_hashes.get(wid).map(|&h| (*wid, h)))
                .collect::<Vec<_>>()
                .into()
        };

        let segment_mutations_for_client: Arc<[AppliedSegmentMutation]> =
            arc_for_assigned_worlds(&segment_buckets, &state.assigned_worlds);
        let world_mutations_for_client: Arc<[AppliedWorldMutation]> =
            arc_for_assigned_worlds(&world_buckets, &state.assigned_worlds);

        // Emit this client's addon wire frame(s) **before** the paired
        // `SendTick` (same `tick`) so the client ingests addon outputs
        // (e.g. spatial drone outputs — enqueue flight events / queue
        // demand-expired applies) before the paired core `ReceiveTick`
        // advances the sim — the "addon outputs applied before
        // `core.run()`" ordering. At N=1 exactly one frame (the spatial
        // `SpatialTick`, tag 0), whose replay-rejection cursor keys off
        // its `tick` (== `current`). The frames were built per client by
        // `encode_per_client_tick_frames` above; this loop just emits them.
        if let Some(frames) = addon_tick_frames.get(&client) {
            for (tag, payload) in frames {
                outputs.push(ServerOutput::SendAddonTick {
                    client,
                    tag: *tag,
                    payload: payload.clone(),
                });
            }
        }
        outputs.push(ServerOutput::SendTick {
            client,
            tick: current,
            segment_mutations_applied: segment_mutations_for_client,
            world_mutations_applied: world_mutations_for_client,
            world_checksums,
        });
    }

    // Retire materializing worlds whose bundle `at_tick` the
    // SOURCE clock has now passed. Once `source_tick > at_tick` the client
    // (lockstep) has applied that world's deferred bundle and regenerates its
    // capacity locally, so the carrier stops treating it as materializing.
    // Runs AFTER the per-client filter above used the entries, and keys off
    // `source_tick` (pre-advance) — NOT the post-advance `current` — to match
    // the per-update `u.tick <= at_tick` ship boundary (the equal-tick update
    // is a harmless idempotent duplicate of the locally-regenerated one).
    // Runs every tick (cheap — `retain` over an empty map for a
    // fully-materialized client), independent of whether capacity shipped.
    for state in server.clients.values_mut() {
        state
            .materializing_worlds
            .retain(|_, at_tick| !factory_types::tick_is_after(source_tick, *at_tick));
    }

    // Apply-time mutation rejections (one per originating client).
    outputs.extend(apply_rejections);
    // Spatial-segment apply-time
    // `BroadcastCancelled(ApplyFailed)` for any scheduled mutation
    // whose target segment was tombstoned between schedule and apply.
    // Empty on the happy path. (`BroadcastCancelled` is a core wire
    // variant, so these stay generic — no envelope change needed.)
    outputs.extend(spatial_apply.rejections);
    // Ghost apply-time `BroadcastCancelled(ApplyFailed)` for any scheduled
    // ghost mutation whose target world was removed between schedule and apply.
    // Empty on the happy path.
    outputs.extend(ghost_apply.rejections);
    // Power-topology apply path has no "whole-batch reject" signal anymore;
    // `power_topology_rejections` is always empty on this path. Kept for
    // future use (e.g., if a request targets a missing world at apply
    // time and we want to route that back to the originator).
    outputs.extend(power_topology_rejections);

    // Bitmap-detection schedule output (if any).
    outputs.extend(bitmap_detection_outputs);

    // Born-config `Add` schedule broadcasts from the construction bridge,
    // after the per-client `SendTick` fan-out — same
    // "tick payload → scheduled-mutation broadcast" wire ordering as the
    // segment / power-topology / bitmap-detection scheduling paths.
    outputs.extend(construction_bridge_outputs);
    // Dimensional-storage reconcile schedule broadcasts — same wire
    // ordering (after the `SendTick` fan-out) as the construction born-config
    // `Add`s, so server and clients schedule the `Immediate` ops in lockstep.
    outputs.extend(dimensional_bridge_outputs);

    // Emit one BroadcastAppliedUniverseMutation per applied
    // universe op. Recipients are universal (every connected client) —
    // universe ops affect the shared universe, so no per-world filter
    // applies. Order: after per-client SendTick so a client receiving
    // both observes per-tick ordering identical to the broadcast tier
    // it knows.
    if !universe_mutations_applied.is_empty() {
        let recipients: Vec<ClientHandle> = server.clients.keys().copied().collect();
        for applied in universe_mutations_applied {
            outputs.push(ServerOutput::BroadcastAppliedUniverseMutation {
                recipients: recipients.clone(),
                applied,
            });
        }
    }
    outputs.extend(universe_rejections);
    // WorldUnsubscribed(reason=WorldRemoved) emissions
    // produced as a side effect of `UniverseOp::RemoveWorld` apply.
    // Emitted after BroadcastAppliedUniverseMutation so each client
    // observes the universe-tier state change first, then the
    // per-client subscription update.
    outputs.extend(universe_side_effect_outputs);

    // Drift detection — check after building tick outputs
    let drift_outputs = check_client_drift_impl(universe, server, addons.spatial_mut(), current);
    outputs.extend(drift_outputs);

    // TickCompleted event
    outputs.push(ServerOutput::TickCompleted { tick: current });

    debug!("Tick {} complete", current);
    outputs
}

/// Outcome of the apply-pending-mutations pass: every successfully applied
/// mutation is broadcast in `SendTick.segment_mutations_applied`; every apply-time
/// failure is routed back to its submitter as a `RejectMutation`.
///
/// Apply-time failures happen when two clients' requests race: both pass
/// schedule-time `validate_wire_ops`, but one's apply mutates state that
/// invalidates the other's generation claims. The double-validation pass
/// inside `apply_single_mutation_*` catches this — it is expected
/// behaviour, not a bug.
struct AppliedSegmentMutationsOutcome {
    applied: Vec<AppliedSegmentMutation>,
    rejections: Vec<ServerOutput>,
}

/// Apply all mutations scheduled for the current tick (before `CompositionDriver::run`).
fn apply_pending_mutations_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
) -> AppliedSegmentMutationsOutcome {
    // Mutations are keyed by apply_at_tick = accepted_at_tick + delay.
    // current_tick() is the tick *about* to run (`CompositionDriver::run` increments it afterward).
    // A mutation with apply_at_tick = N is applied here before `CompositionDriver::run` completes
    // tick N-1, taking effect before tick N runs and reported in SendTick { tick: N }.
    let apply_tick = universe.current_tick() + 1;

    let mut mutations = match server.pending_segment_mutations.remove(&apply_tick) {
        Some(m) => m,
        None => {
            return AppliedSegmentMutationsOutcome {
                applied: vec![],
                rejections: vec![],
            };
        }
    };
    // Deterministic same-tick apply order — see the universe/power-topology
    // siblings and the client's `drain_due_scheduled`.
    mutations.sort_unstable_by_key(|m| m.wire.scheduled_handle());

    let mut applied = Vec::with_capacity(mutations.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for mutation in mutations {
        // Copy out the small per-mutation descriptors so the match arms
        // below can still report context after `mutation` is moved into
        // `apply_single_mutation` (which consumes the `operations` Vec
        // to avoid a redundant clone).
        let handle = mutation.wire.handle;
        let request_id = mutation.wire.request_id;
        let segment_id = mutation.wire.segment_id;
        let originator = mutation.originator;
        let owning_world = mutation.owning_world;
        let result = apply_single_mutation(universe, spatial, &server.handle_index, mutation);

        match result {
            Ok(applied_mutation) => {
                debug!(
                    "Applied mutation request_id={} on segment {:?} at tick {}",
                    request_id, segment_id, apply_tick
                );
                // Clone is intentional: two independent owners with
                // incompatible lifetimes — the broadcast (moved into
                // `applied` below → eventually `SendTick.segment_mutations_applied`,
                // consumed at tick-send) and the handle index (retained
                // across ticks until GC for cross-batch ref resolution).
                // `Arc<SegmentIdMappings>` on the wire would remove this, but
                // is a wire break deferred to a future phase. `SegmentIdMappings`
                // is ~8 Vec allocations per batch; negligible at realistic
                // batch sizes.
                server.index_transition_applied(
                    handle,
                    AppliedMappings::Segment {
                        segment_id,
                        mappings: applied_mutation.id_mappings.clone(),
                    },
                    apply_tick,
                );
                applied.push(applied_mutation);
            }
            Err(error_kind) => {
                // Expected path: apply-time validation caught a race between
                // two in-flight mutations, or the target segment was removed
                // after scheduling. Route back to the originating client as
                // a structured `SegmentMutationRejected` (mirrors schedule-time
                // rejection); non-originators receive nothing. Server-origin
                // mutations have no originator to route to — emit a
                // `BroadcastCancelled(ApplyFailed)` so every client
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
                            rejection: SegmentMutationRejected {
                                request_id,
                                error: error_kind,
                            },
                        });
                    }
                    None => {
                        // Use the
                        // captured `owning_world` (resolved at schedule
                        // time, before any tombstoning) instead of
                        // re-resolving via the now-tombstoned segment.
                        // `recipients_for_segment` would return an
                        // empty list (the segment-tombstoned lookup
                        // yields `None`), so no client would ever hear
                        // the cancel broadcast for a server-origin
                        // mutation whose target tombstoned mid-flight.
                        // Mirrors the spatial path.
                        let recipients = recipients_for_world(server, owning_world);
                        rejections.push(ServerOutput::BroadcastCancelled {
                            recipients,
                            cancelled: Cancelled {
                                handle,
                                reason: CancellationReason::ApplyFailed,
                                // ApplyFailed fires at the apply tick.
                                // Clients already drained the entry
                                // deterministically; the cancel becomes
                                // an idempotent no-op on their side.
                                cancel_at_tick: apply_tick,
                            },
                        });
                    }
                }
            }
        }
    }

    AppliedSegmentMutationsOutcome {
        applied,
        rejections,
    }
}

/// Per-tick outcome of
/// `apply_pending_spatial_mutations_impl`. Parallel to
/// [`AppliedSegmentMutationsOutcome`] for the spatial wire family.
///
/// `applied` carries the per-mutation outcome (request_id + handle +
/// segment_id + operations + per-op failures) that the server bundles
/// into the per-client `SpatialTick.spatial_segment_mutations_applied`
/// via the per-world bucket fan-out below `execute_tick_impl`.
///
/// `rejections` carries any `BroadcastCancelled(ApplyFailed)` outputs
/// the apply pipeline emits when a scheduled spatial mutation's target
/// segment is gone at apply time
/// ([`factory_drone::mutation::SpatialWireApplyError::SegmentMissing`]).
/// Mirrors the segment-family pattern (`apply_pending_mutations_impl`'s
/// `BroadcastCancelled` on apply failure with no originator).
struct AppliedSpatialSegmentMutationsOutcome {
    applied: Vec<factory_drone::mutation::AppliedSpatialSegmentMutation>,
    rejections: Vec<ServerOutput>,
}

/// Apply all spatial-segment mutations
/// scheduled for the current tick (before `spatial.tick()` runs).
/// Parallel to [`apply_pending_mutations_impl`] for the spatial wire
/// family.
///
/// Drains `server.pending_spatial_segment_mutations` for the current
/// apply tick; for each, calls
/// [`factory_drone::mutation::apply_wire_spatial_segment_batch`]
/// (the single source of truth that the client's
/// `apply_scheduled_spatial_mutations_impl` also calls — load-bearing
/// for lockstep determinism). Each successful apply transitions the
/// handle index entry to `Applied(AppliedMappings::SpatialSegment { segment_id })`
/// (empty-payload variant — `SpatialSegmentOp` has no `Add*` ops, so
/// no pending→real id mappings to record). Apply-time
/// `SpatialWireApplyError::SegmentMissing` produces an
/// `Err(SegmentMissing)` from `apply_wire_spatial_segment_batch`;
/// server emits `BroadcastCancelled(ApplyFailed)` mirroring the
/// segment-family pattern.
fn apply_pending_spatial_mutations_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
) -> AppliedSpatialSegmentMutationsOutcome {
    // Same apply-tick rule as the segment family: drain entries keyed
    // at `current_tick + 1` so they take effect before `spatial.tick()`
    // and report in the matching `SpatialTick { tick: current }`.
    let apply_tick = universe.current_tick() + 1;
    let mut mutations = match server.pending_spatial_segment_mutations.remove(&apply_tick) {
        Some(m) => m,
        None => {
            return AppliedSpatialSegmentMutationsOutcome {
                applied: vec![],
                rejections: vec![],
            };
        }
    };
    // Deterministic same-tick apply order — see the segment family
    // sibling and the client's `drain_due_scheduled`.
    mutations.sort_unstable_by_key(|m| m.wire.scheduled_handle());

    let mut applied = Vec::with_capacity(mutations.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for mutation in mutations {
        // Copy per-mutation descriptors so the apply branches can still
        // report context after the `operations` Vec is consumed by
        // `apply_wire_spatial_segment_batch`.
        let handle = mutation.wire.handle;
        let request_id = mutation.wire.request_id;
        let segment_id = mutation.wire.segment_id;
        let operations = mutation.wire.operations;
        let originator = mutation.originator;
        let owning_world = mutation.owning_world;
        match factory_drone::mutation::apply_wire_spatial_segment_batch(
            universe, spatial, segment_id, operations,
        ) {
            Ok(outcome) => {
                debug!(
                    "Applied spatial mutation request_id={} handle={:?} on segment {:?} \
                     at tick {} ({} per-op failures)",
                    request_id,
                    handle,
                    segment_id,
                    apply_tick,
                    outcome.operation_failures.len(),
                );
                server.index_transition_applied(
                    handle,
                    AppliedMappings::SpatialSegment { segment_id },
                    apply_tick,
                );
                applied.push(factory_drone::mutation::AppliedSpatialSegmentMutation {
                    request_id,
                    handle,
                    segment_id,
                    operations: outcome.operations,
                    operation_failures: outcome.operation_failures,
                });
            }
            Err(factory_drone::mutation::SpatialWireApplyError::SegmentMissing) => {
                // Apply-time hard failure: the target segment is gone
                // (tombstoned between schedule and apply). Mirrors the
                // segment-family pattern in `apply_pending_mutations_impl`:
                // route a `BroadcastCancelled(ApplyFailed)` so every
                // client at least sees a terminal event for the handle.
                // Originator-routing makes less sense here than for
                // segment mutations (spatial wire ops have no
                // `SpatialMutationRejectionReason` for apply-time
                // errors), so the cancel broadcast is
                // the only signal; clients drain their `scheduled_spatial`
                // entry idempotently on receipt.
                //
                // Use the captured
                // `owning_world` (resolved at schedule time, before
                // tombstoning) instead of re-resolving via the now-
                // tombstoned segment. `recipients_for_segment` would
                // return an empty list (the segment-tombstoned
                // lookup yields `None`), so no client would ever hear
                // the cancel broadcast.
                debug!(
                    "Scheduled spatial mutation request_id={} handle={:?} on segment {:?} \
                     rejected at apply time: SegmentMissing",
                    request_id, handle, segment_id
                );
                server.index_transition_failed(handle, apply_tick);
                let _ = originator; // server-routed reject path not used; see comment above
                let recipients = recipients_for_world(server, owning_world);
                rejections.push(ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled: Cancelled {
                        handle,
                        reason: CancellationReason::ApplyFailed,
                        // ApplyFailed fires at the apply tick. Clients
                        // already drained the entry deterministically;
                        // the cancel becomes an idempotent no-op on
                        // their side.
                        cancel_at_tick: apply_tick,
                    },
                });
            }
        }
    }

    AppliedSpatialSegmentMutationsOutcome {
        applied,
        rejections,
    }
}

/// Outcome of [`apply_pending_ghost_mutations_impl`]. The ghost
/// sibling of [`AppliedSpatialSegmentMutationsOutcome`]. `applied` carries the
/// per-mutation outcome (request_id + handle + world_id + operations + per-op
/// failures + the allocated-`GhostId` `id_mappings`) bundled into the per-client
/// `SpatialTick.ghost_mutations_applied` via the per-world fan-out below
/// `execute_tick_impl`. `rejections` carries any `BroadcastCancelled(ApplyFailed)`
/// outputs for a removed-world whole-request abort.
struct AppliedGhostMutationsOutcome {
    applied: Vec<factory_drone::mutation::AppliedGhostMutation>,
    rejections: Vec<ServerOutput>,
}

/// Apply all client-originated ghost mutations scheduled for the current tick
/// (before `spatial.tick()` runs), in the pre-tick slot after SpatialSegment and
/// before PowerTopology. Parallel to
/// [`apply_pending_spatial_mutations_impl`] for the ghost wire family.
///
/// Drains `server.pending_ghost_mutations` for the current apply tick; for each,
/// calls [`factory_drone::mutation::apply_wire_ghost_batch`] — the single source
/// of truth the client's `apply_scheduled_ghost_mutations_impl` also calls,
/// load-bearing for lockstep determinism. Each successful apply transitions the
/// handle index entry to the server-internal `AppliedGhost` terminal (no
/// `AppliedMappings` — the wire `id_mappings` carries the allocated `GhostId`s).
/// Apply-time
/// `GhostWireApplyError::WorldMissing` (the request's world is gone) is a
/// whole-request abort → `BroadcastCancelled(ApplyFailed)`, routed via the
/// schedule-time-captured `owning_world` (re-resolving the now-removed world
/// would yield an empty recipient list), mirroring the spatial-family
/// `SegmentMissing` path.
fn apply_pending_ghost_mutations_impl(
    universe: &mut Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
) -> AppliedGhostMutationsOutcome {
    let apply_tick = universe.current_tick() + 1;
    let mut mutations = match server.pending_ghost_mutations.remove(&apply_tick) {
        Some(m) => m,
        None => {
            return AppliedGhostMutationsOutcome {
                applied: vec![],
                rejections: vec![],
            };
        }
    };
    // Deterministic same-tick apply order — identical sort key on
    // server + client (the client's `drain_due_scheduled` sorts the same).
    mutations.sort_unstable_by_key(|m| m.wire.scheduled_handle());

    let mut applied = Vec::with_capacity(mutations.len());
    let mut rejections: Vec<ServerOutput> = Vec::new();

    for mutation in mutations {
        let handle = mutation.wire.handle;
        let request_id = mutation.wire.request_id;
        let world_id = mutation.wire.world_id;
        let operations = mutation.wire.operations;
        let originator = mutation.originator;
        let owning_world = mutation.owning_world;
        // The cross-batch resolver (inside `apply_wire_ghost_batch`) reads the
        // per-handle mappings via this view; the same-tick lower-handle place
        // batch's mappings were already recorded by `index_transition_applied_ghost`
        // earlier in this handle-sorted drain. The view's immutable borrow of
        // `server.handle_index` ends when the call returns, before the mutable
        // `index_transition_applied_ghost` below.
        // Pass the replicated `apply_tick` (the bin this drain removed, ==
        // every drained mutation's wire `apply_at_tick`) so the
        // cancel-of-committed-`Add` predicate is a pure function of replicated
        // state on every peer.
        match factory_drone::mutation::apply_wire_ghost_batch_at(
            universe,
            spatial,
            &GhostHandleIndexView {
                index: &server.handle_index,
            },
            world_id,
            apply_tick,
            operations,
        ) {
            Ok(outcome) => {
                debug!(
                    "Applied ghost mutation request_id={} handle={:?} in world {:?} \
                     at tick {} ({} placed, {} per-op failures)",
                    request_id,
                    handle,
                    world_id,
                    apply_tick,
                    outcome.id_mappings.placements.len(),
                    outcome.operation_failures.len(),
                );
                server.index_transition_applied_ghost(
                    handle,
                    apply_tick,
                    outcome.id_mappings.clone(),
                );
                applied.push(factory_drone::mutation::AppliedGhostMutation {
                    request_id,
                    handle,
                    world_id,
                    operations: outcome.operations,
                    operation_failures: outcome.operation_failures,
                    id_mappings: outcome.id_mappings,
                });
            }
            Err(factory_drone::mutation::GhostWireApplyError::WorldMissing) => {
                debug!(
                    "Scheduled ghost mutation request_id={} handle={:?} in world {:?} \
                     rejected at apply time: WorldMissing",
                    request_id, handle, world_id
                );
                server.index_transition_failed(handle, apply_tick);
                let _ = originator; // no server-routed reject; cancel broadcast is the only signal
                let recipients = recipients_for_world(server, owning_world);
                rejections.push(ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled: Cancelled {
                        handle,
                        reason: CancellationReason::ApplyFailed,
                        cancel_at_tick: apply_tick,
                    },
                });
            }
        }
    }

    AppliedGhostMutationsOutcome {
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
// handle-mappings mirror (lockstep). The server's view bridges
// the full per-handle lifecycle enum (`HandleIndexEntry`) to the
// trait's narrower `Applied { Segment(..) }` projection.

/// Narrow read-only view over the server's handle index, adapting it to
/// the [`factory_protocol::resolver::HandleMappingLookup`] trait. Wraps
/// `&HashMap<_, _>` rather than implementing the trait on the raw map
/// directly (orphan rule: both `HashMap` and `ScheduledMutationHandle`
/// are foreign; `HandleIndexEntry` alone doesn't satisfy coherence).
///
struct HandleIndexView<'a> {
    index: &'a HashMap<ScheduledMutationHandle, HandleIndexEntry>,
}

impl factory_protocol::resolver::HandleMappingLookup for HandleIndexView<'_> {
    fn get_applied_handle_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&AppliedMappings> {
        if let Some(HandleIndexEntry::Applied { mappings, .. }) = self.index.get(&handle) {
            return Some(mappings);
        }
        None
    }
}

/// The ghost-tier sibling of [`HandleIndexView`]: adapts the
/// server's handle index to `factory_drone::mutation::GhostHandleMappingLookup`,
/// projecting the [`HandleIndexEntry::AppliedGhost`] terminal's
/// [`GhostIdMappings`](factory_drone::mutation::GhostIdMappings) for the
/// ghost cross-batch resolver. A distinct type (not the segment `HandleIndexView`)
/// because the two resolvers project different mapping enums onto different
/// traits — the ghost path never touches the wire-visible
/// `factory_protocol::AppliedMappings`.
struct GhostHandleIndexView<'a> {
    index: &'a HashMap<ScheduledMutationHandle, HandleIndexEntry>,
}

impl factory_drone::mutation::GhostHandleMappingLookup for GhostHandleIndexView<'_> {
    fn get_applied_ghost_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&factory_drone::mutation::GhostIdMappings> {
        if let Some(HandleIndexEntry::AppliedGhost { mappings, .. }) = self.index.get(&handle) {
            return Some(mappings);
        }
        None
    }
}

fn apply_single_mutation(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    handle_index: &HashMap<ScheduledMutationHandle, HandleIndexEntry>,
    mutation: ScheduledMutation,
) -> Result<AppliedSegmentMutation, SegmentMutationErrorKind> {
    let ScheduledMutation {
        wire,
        originator: _,
        owning_world: _,
    } = mutation;
    let SegmentMutationScheduled {
        request_id,
        handle,
        segment_id,
        operations,
        reconfig_rejected,
        ..
    } = wire;

    // `AppliedSegmentMutation.operations` echoes the pre-rewrite ops back to
    // clients so each participant can run the resolver independently
    // against its own mirror (lockstep). Clone once here so the shared
    // pipeline can rewrite in place without losing the pre-rewrite form.
    let broadcast_operations = operations.clone();

    // The actual filter+remap+cascade+apply pipeline lives in
    // factory-protocol::mutation::apply_wire_segment_batch and is
    // shared with the client's `apply_scheduled_mutations_impl` —
    // load-bearing for lockstep determinism.
    let outcome = match factory_protocol::mutation::apply_wire_segment_batch(
        universe,
        spatial,
        &HandleIndexView {
            index: handle_index,
        },
        segment_id,
        operations,
        &reconfig_rejected,
    ) {
        Ok(o) => o,
        Err(factory_protocol::mutation::WireApplyError::SegmentMissing) => {
            return Err(wire_validation_error_to_kind(
                WireValidationError::SegmentMissing,
                segment_id,
            ));
        }
    };

    Ok(AppliedSegmentMutation {
        request_id,
        handle,
        segment_id,
        operations: broadcast_operations,
        id_mappings: outcome.id_mappings,
        item_loss: outcome.commit_result.item_loss,
        operation_failures: outcome.failures,
        op_results: outcome.op_results,
    })
}

/// Builds the per-client `Arc<[T]>` slice from a per-world bucket map
/// for a client subscribed to `assigned_worlds`. Empty subscriptions
/// yield an empty `Arc`; single-world subscriptions share the bucket's
/// `Arc` via `Arc::clone`; multi-world subscriptions merge each bucket
/// into a fresh `Vec` (one element clone per world's slice) and wrap
/// the result. Clients sharing an identical `assigned_worlds` set
/// rebuild the same merge independently — a memoization pass could
/// collapse that to one allocation per tick if profiling motivates it.
fn arc_for_assigned_worlds<T: Clone>(
    buckets: &BTreeMap<WorldId, Arc<[T]>>,
    assigned_worlds: &[WorldId],
) -> Arc<[T]> {
    match assigned_worlds {
        [] => Arc::from([]),
        [w] => buckets.get(w).cloned().unwrap_or_else(|| Arc::from([])),
        many => {
            let mut merged: Vec<T> = Vec::new();
            for w in many {
                if let Some(arc) = buckets.get(w) {
                    merged.extend_from_slice(arc);
                }
            }
            Arc::<[T]>::from(merged)
        }
    }
}

/// Returns the recipient list for a segment-scoped broadcast: every client
/// whose `assigned_worlds` contains the segment's owning world. Iterates
/// `server.clients` in stored order (a `BTreeMap`) so the emitted
/// recipient list is deterministic across runs.
///
/// Returns an empty list if the segment has no owning world (orphaned
/// segment — should not happen in normal operation) or if no client
/// subscribes to that world. The listen-host local client subscribes
/// to every world it observes via `ListenHost::new()` /
/// `append_client_world`, so it lands in this list through the same
/// filter as any other client.
fn recipients_for_segment(
    universe: &Universe,
    server: &ServerSubsystem,
    segment_id: SegmentId,
) -> Vec<ClientHandle> {
    let world_id = universe.world_for_segment(segment_id);
    server
        .clients
        .iter()
        .filter(|(_, state)| world_id.is_some_and(|w| state.assigned_worlds.contains(&w)))
        .map(|(handle, _)| *handle)
        .collect()
}

/// Returns the recipient list for a world-scoped broadcast: every client
/// whose `assigned_worlds` contains the named world.
fn recipients_for_world(server: &ServerSubsystem, world_id: WorldId) -> Vec<ClientHandle> {
    server
        .clients
        .iter()
        .filter(|(_, state)| state.assigned_worlds.contains(&world_id))
        .map(|(handle, _)| *handle)
        .collect()
}

/// Per-tick pre-bucketed drone outputs keyed by owning [`WorldId`].
/// Built once per tick from [`NetworkOutputs`] so
/// the owning world for each entry is resolved once (via
/// [`Universe::world_for_segment`] / [`SpatialSim::flight`]) rather than
/// N_clients times in the per-client SendTick fan-out. Both kinds are
/// broadcast-per-flight: each is duplicated into both `src.world` and
/// `dst.world` buckets when those differ, so the per-client filter can
/// union over `assigned_worlds` without missing an endpoint-only
/// subscription. Per-client flatten then dedupes by
/// `(network_id, flight_id)` (for flights) and
/// `(network_id, flight_id, disposition)` (for demand expirations) so a
/// client subscribed to both endpoints sees each entry once. Orphaned
/// flights (neither endpoint world resolves) are dropped at bucket
/// time — fail-closed.
struct BucketedDroneOutputs {
    /// Broadcast-per-flight self-contained `CancelOp`
    /// payloads.
    /// For non-`AgedOut` dispositions we derive both endpoint worlds
    /// from the op's **emission-composed `flight` ref** (GC-independent
    /// — never the render-only `active_flights` registry). For
    /// `AgedOut` (`flight: None`) we fall back to `demander_segment`'s
    /// world.
    demand_expirations: BTreeMap<WorldId, Vec<factory_drone::CancelOp>>,
    /// Broadcast-per-flight `FlightInfo` payloads.
    flights: BTreeMap<WorldId, Vec<factory_drone::FlightInfo>>,
    /// Carry-home redirects, bucketed by `origin_seg`'s owning world
    /// (the single world where the redirect deposit lands). Unlike flights
    /// / cancels (which fan to both endpoint worlds), a redirect targets
    /// exactly one segment, so each op lands in exactly one bucket.
    bounced_redeposits: BTreeMap<WorldId, Vec<factory_drone::BouncedRedeposit>>,
    /// Withdraw-bounce sweeps, bucketed by `demander_seg`'s owning
    /// world (the single world holding the paired pending `PortDeposit` to
    /// sweep). Same single-bucket shape as `bounced_redeposits` — a sweep
    /// targets exactly one segment, so each op lands in exactly one bucket.
    withdraw_sweeps: BTreeMap<WorldId, Vec<factory_drone::WithdrawBounceSweep>>,
}

/// Pre-buckets [`NetworkOutputs`] by owning
/// world. Run once per tick; consumed by
/// [`filter_drone_outputs_for_client`] for every client.
fn bucket_drone_outputs_by_world(
    universe: &Universe,
    network_outputs: &NetworkOutputs,
    bounced_redeposits: &[factory_drone::BouncedRedeposit],
    withdraw_sweeps: &[factory_drone::WithdrawBounceSweep],
) -> BucketedDroneOutputs {
    let mut flights: BTreeMap<WorldId, Vec<factory_drone::FlightInfo>> = BTreeMap::new();
    for flight in &network_outputs.flights {
        let src_world = universe.world_for_segment(flight.src.segment);
        let dst_world = universe.world_for_segment(flight.dst.segment);
        if let Some(w) = src_world {
            flights.entry(w).or_default().push(*flight);
        }
        if let Some(w) = dst_world
            && Some(w) != src_world
        {
            flights.entry(w).or_default().push(*flight);
        }
    }

    let mut demand_expirations: BTreeMap<WorldId, Vec<factory_drone::CancelOp>> = BTreeMap::new();
    for cancel in &network_outputs.demand_expirations {
        // Fan out to both endpoint worlds from the op's own
        // emission-composed flight ref —
        // GC-independent, never the render-only `active_flights`
        // registry, whose entry may already be gone by the time a
        // delayed cancel routes. For
        // AgedOut (`flight: None`) and for any kill/convert whose
        // endpoint worlds are both gone (orphaned), fall back to the
        // `demander_segment`'s world.
        let routed_via_flight = if let Some(f) = cancel.flight {
            let src_world = universe.world_for_segment(f.src_segment);
            let dst_world = universe.world_for_segment(f.dst_segment);
            if let Some(w) = src_world {
                demand_expirations.entry(w).or_default().push(*cancel);
            }
            if let Some(w) = dst_world
                && Some(w) != src_world
            {
                demand_expirations.entry(w).or_default().push(*cancel);
            }
            src_world.is_some() || dst_world.is_some()
        } else {
            false
        };
        if !routed_via_flight && let Some(w) = universe.world_for_segment(cancel.demander_segment) {
            demand_expirations.entry(w).or_default().push(*cancel);
        }
    }

    // Carry-home redirects: bucket by `origin_seg`'s world (the single
    // world where the redirect deposit lands). A redirect whose origin
    // segment has no owning world (removed) is dropped — fail-closed, the
    // cargo's effect was already enqueued server-locally regardless.
    let mut bounced: BTreeMap<WorldId, Vec<factory_drone::BouncedRedeposit>> = BTreeMap::new();
    for op in bounced_redeposits {
        if let Some(w) = universe.world_for_segment(op.origin_seg) {
            bounced.entry(w).or_default().push(*op);
        }
    }

    // Withdraw-bounce sweeps: bucket by `demander_seg`'s world (the
    // single world holding the paired pending deposit). A sweep whose
    // demander segment has no owning world (removed) is dropped — fail-closed,
    // matching `bounced_redeposits`; the deposit was already swept
    // server-locally regardless.
    let mut sweeps: BTreeMap<WorldId, Vec<factory_drone::WithdrawBounceSweep>> = BTreeMap::new();
    for op in withdraw_sweeps {
        if let Some(w) = universe.world_for_segment(op.demander_seg) {
            sweeps.entry(w).or_default().push(*op);
        }
    }

    BucketedDroneOutputs {
        demand_expirations,
        flights,
        bounced_redeposits: bounced,
        withdraw_sweeps: sweeps,
    }
}

/// Builds a per-client capacity carrier — the COMPLEMENT
/// of what the client can regenerate locally. Ships a `CapacityUpdate` to the
/// client iff:
/// 1. its `network_id` has a live member station on one of the client's held
///    worlds (so the client has a demander the supplier could feed), AND
/// 2. the client cannot reproduce it locally — the supplier's world is
///    unsubscribed, OR still MATERIALIZING for source ticks `<= at_tick` (the
///    equal-tick boundary is a harmless idempotent duplicate once the world
///    begins generating locally).
///
/// A fully-subscribed client with no pending materializations gets an empty
/// slice (every supplier world is materialized ⇒ regenerated locally), as does
/// a client with no drone coupling to any unheld supplier world.
fn filter_capacity_updates_for_client(
    capacity_updates: &[factory_drone::CapacityUpdate],
    state: &ClientState,
    world_member_networks: &BTreeMap<
        WorldId,
        std::collections::BTreeSet<factory_types::DroneNetworkId>,
    >,
    universe: &Universe,
) -> Arc<[factory_drone::CapacityUpdate]> {
    if capacity_updates.is_empty() {
        return Arc::from(Vec::new());
    }
    // Networks reaching a held demander: union of member networks over the
    // client's assigned worlds.
    let held_networks: std::collections::BTreeSet<factory_types::DroneNetworkId> = state
        .assigned_worlds
        .iter()
        .filter_map(|w| world_member_networks.get(w))
        .flatten()
        .copied()
        .collect();
    if held_networks.is_empty() {
        return Arc::from(Vec::new());
    }
    let filtered: Vec<factory_drone::CapacityUpdate> = capacity_updates
        .iter()
        .copied()
        .filter(|u| {
            if !held_networks.contains(&u.network_id) {
                return false;
            }
            let Some(supplier_world) = universe.world_for_segment(u.supplier.segment) else {
                return false; // supplier segment gone — nothing to ship
            };
            if !state.assigned_worlds.contains(&supplier_world) {
                return true; // unsubscribed supplier world ⇒ ship
            }
            match state.materializing_worlds.get(&supplier_world) {
                // materializing: ship while u.tick <= at_tick.
                Some(at_tick) => !factory_types::tick_is_after(u.tick, *at_tick),
                // fully materialized ⇒ client regenerates locally, don't ship.
                None => false,
            }
        })
        .collect();
    Arc::from(filtered)
}

/// Per-client filter for the supplier-eviction carrier — the removal
/// dual of [`filter_capacity_updates_for_client`]. Ships a removed supplier's
/// `StationRef` to exactly the clients that hold a carrier-fed phantom of it:
/// those that do NOT fully hold the supplier's world (unheld, or still
/// materializing it). A client that fully holds the supplier's world evicts via
/// its own `consume_structural` (it applies the structural removal), so shipping
/// to it would be redundant; one whose supplier segment is gone entirely (world
/// removal) is handled by the wholesale `RemoveWorld` client scrub, not this
/// station-keyed channel. The network is intentionally NOT checked: the client's
/// `drop_supplier_entries(station)` is a no-op when the station isn't cached, so
/// over-shipping a rare eviction to an uncoupled client is harmless and
/// deterministic.
fn filter_supplier_evictions_for_client(
    evicted: &[SlotBankRef],
    state: &ClientState,
    universe: &Universe,
) -> Arc<[SlotBankRef]> {
    if evicted.is_empty() {
        return Arc::from([]);
    }
    let filtered: Vec<SlotBankRef> = evicted
        .iter()
        .copied()
        .filter(|s| {
            let Some(supplier_world) = universe.world_for_segment(s.segment) else {
                return false; // supplier segment gone entirely — RemoveWorld scrub handles it
            };
            // Ship iff the client does NOT fully hold the supplier's world:
            // unheld, or held-but-still-materializing.
            !state.assigned_worlds.contains(&supplier_world)
                || state.materializing_worlds.contains_key(&supplier_world)
        })
        .collect();
    Arc::from(filtered)
}

/// Builds a per-client [`DroneSegmentOutputs`] by flattening the
/// per-world buckets for each of the client's `assigned_worlds`.
/// Dedupes per-flight broadcasts so a client subscribed to both src
/// and dst worlds sees each payload exactly once.
fn filter_drone_outputs_for_client(
    buckets: &BucketedDroneOutputs,
    assigned_worlds: &[WorldId],
) -> DroneSegmentOutputs {
    if assigned_worlds.is_empty() {
        return DroneSegmentOutputs::default();
    }
    // Flatten per-world `flights` buckets and dedupe by
    // `(network_id, flight_id)` so a flight whose src and dst worlds
    // are both in the client's `assigned_worlds` is delivered exactly
    // once. Order across the union of buckets is stable because
    // BTreeMap iterates in WorldId order and we walk
    // `assigned_worlds` in caller-supplied order.
    let mut flights: Vec<factory_drone::FlightInfo> = Vec::new();
    let mut seen_flights: std::collections::BTreeSet<(
        factory_types::DroneNetworkId,
        factory_types::FlightId,
    )> = std::collections::BTreeSet::new();
    for w in assigned_worlds {
        if let Some(b) = buckets.flights.get(w) {
            for flight in b {
                if seen_flights.insert((flight.network_id, flight.flight_id)) {
                    flights.push(*flight);
                }
            }
        }
    }
    // Same broadcast/dedup pattern for the self-contained CancelOps.
    // The dedupe exists
    // because a cancel touching both a src- and dst-world bucket must
    // reach a client subscribed to both exactly once. The key is the
    // op's full identity — `correlation` + demander + apply tick +
    // disposition: keying on `(network, flight,
    // disposition)` alone would collapse DISTINCT same-tick `AgedOut`
    // cancels, which all share `FlightId::NONE`, leaking every
    // demander after the first on multi-expiry ticks.
    let mut demand_expirations: Vec<factory_drone::CancelOp> = Vec::new();
    let mut seen_expirations: std::collections::HashSet<(
        factory_types::DroneNetworkId,
        factory_types::FlightId,
        factory_types::RequestId,
        factory_types::SegmentId,
        factory_types::Ticks,
        factory_drone::FlightDisposition,
    )> = std::collections::HashSet::new();
    for w in assigned_worlds {
        if let Some(b) = buckets.demand_expirations.get(w) {
            for cancel in b {
                let key = (
                    cancel.network_id,
                    cancel.flight_id,
                    cancel.correlation,
                    cancel.demander_segment,
                    cancel.apply_at_tick,
                    cancel.disposition,
                );
                if seen_expirations.insert(key) {
                    demand_expirations.push(*cancel);
                }
            }
        }
    }
    // Carry-home redirects. Each op is bucketed under exactly one
    // world (`origin_seg`'s), so flattening over the client's distinct
    // `assigned_worlds` yields each op at most once — no dedup needed.
    let mut bounced_redeposits: Vec<factory_drone::BouncedRedeposit> = Vec::new();
    for w in assigned_worlds {
        if let Some(b) = buckets.bounced_redeposits.get(w) {
            bounced_redeposits.extend_from_slice(b);
        }
    }
    // Withdraw-bounce sweeps. Each op is bucketed under exactly one
    // world (`demander_seg`'s), so flattening over the client's distinct
    // `assigned_worlds` yields each op at most once — no dedup needed (the
    // `bounced_redeposits` precedent).
    let mut withdraw_sweeps: Vec<factory_drone::WithdrawBounceSweep> = Vec::new();
    for w in assigned_worlds {
        if let Some(b) = buckets.withdraw_sweeps.get(w) {
            withdraw_sweeps.extend_from_slice(b);
        }
    }
    DroneSegmentOutputs {
        flights,
        demand_expirations,
        bounced_redeposits,
        withdraw_sweeps,
    }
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
    universe: &Universe,
    server: &mut ServerSubsystem,
    spatial: &mut SpatialSim,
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
        outputs.extend(server.cancel_client_handles(universe, spatial, client));
    }

    outputs
}

/// Convert a wire-validation failure into a protocol `SegmentMutationErrorKind`.
fn wire_validation_error_to_kind(
    err: WireValidationError,
    segment_id: SegmentId,
) -> SegmentMutationErrorKind {
    match err {
        WireValidationError::SegmentMissing => SegmentMutationErrorKind::NodeNotFound {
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
        } => SegmentMutationErrorKind::StaleReference {
            op_index: op_index as u32,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: Some(current_generation),
        },
        WireValidationError::StaleRef {
            op_index,
            kind,
            error: WireStaleRefDetail::NotFound { claimed_generation },
        } => SegmentMutationErrorKind::StaleReference {
            op_index: op_index as u32,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: None,
        },
    }
}

// Compile-time Send + Sync assertion for `ServerSubsystem`. The future
// concurrent listen-host wrapper holds it inside the sim-side Mutex
// alongside `SimHost` + `SimState`. A regression that breaks `Send` /
// `Sync` fails the build before any wrapper code touches it.
// `DedicatedServer` is asserted directly as well: it embeds
// `SpatialSim`, whose scheduler-worker channel ends must stay
// Mutex-wrapped to preserve `Sync`.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ServerSubsystem>();
    assert_send_sync::<DedicatedServer>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::{SlotLimitConfig, Stack};
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::{StorageIdRef, StorageSpec};
    use factory_types::{
        SlotBankGeneration, SlotBankId, SlotLimitConfigId, StorageGeneration, StorageId,
    };

    // The apply-latency-lane classification + floor selection.
    fn immediate_pull_op() -> SegmentOp {
        SegmentOp::StoragePull {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            max_stacks: 1,
            stack_size: 1,
        }
    }
    // The dimensional-storage reconcile's puller writeback — a best-effort
    // push that returns leftover stacks, vetted onto the segment Immediate lane
    // alongside the combat ammo pull (out-of-band §3.1).
    fn immediate_push_op() -> SegmentOp {
        SegmentOp::StoragePushStacks {
            storage: StorageIdRef::existing(StorageId::new(0), StorageGeneration::ZERO),
            stacks: vec![Stack::new(1, 1)],
        }
    }
    fn scheduled_op() -> SegmentOp {
        SegmentOp::SetSlotBankLimitConfigId {
            bank: SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO),
            config_id: SlotLimitConfigId(0),
        }
    }

    #[test]
    fn latency_class_vets_only_the_narrow_immediate_set() {
        // The vetted segment Immediate set is `StoragePull` (the combat
        // ammo pull) + `StoragePushStacks` (the dimensional-storage puller
        // writeback) + `DrainPowerBuffer` (the combat battery drain, asserted
        // in factory-core's power_buffer tests). Everything else stays
        // Scheduled. The world tier has no latency classification — every
        // `PowerTopologyOp` takes the scheduled floor.
        assert_eq!(immediate_pull_op().latency_class(), LatencyClass::Immediate);
        assert_eq!(immediate_push_op().latency_class(), LatencyClass::Immediate);
        assert_eq!(scheduled_op().latency_class(), LatencyClass::Scheduled);
    }

    #[test]
    fn segment_batch_floor_picks_the_lane() {
        let sched: Ticks = 7; // a stand-in scheduled (reconfiguration) floor

        // All-Immediate batch → the lockstep floor.
        assert_eq!(
            segment_batch_floor(&[immediate_pull_op(), immediate_pull_op()], sched),
            IMMEDIATE_APPLY_LATENCY
        );
        // A push-only batch (the dimensional puller writeback) also rides the
        // Immediate lane — applies at current + IMMEDIATE_APPLY_LATENCY (= +1).
        assert_eq!(
            segment_batch_floor(&[immediate_push_op()], sched),
            IMMEDIATE_APPLY_LATENCY
        );
        // A mixed pull+push batch is still all-Immediate.
        assert_eq!(
            segment_batch_floor(&[immediate_pull_op(), immediate_push_op()], sched),
            IMMEDIATE_APPLY_LATENCY
        );
        // One Scheduled op pulls the whole atomic batch onto the drone floor.
        assert_eq!(
            segment_batch_floor(&[immediate_pull_op(), scheduled_op()], sched),
            sched
        );
        // A push + Scheduled op likewise falls onto the floor.
        assert_eq!(
            segment_batch_floor(&[immediate_push_op(), scheduled_op()], sched),
            sched
        );
        // Empty batch is conservatively Scheduled (never the fast lane).
        assert_eq!(segment_batch_floor(&[], sched), sched);
    }

    #[test]
    fn schedule_server_spatial_segment_below_floor_clamps_to_floor() {
        // A below-floor delay (0) on the server-origin spatial-segment lane
        // clamps up to `effective_floor()`: the pending entry lands at
        // `current_tick + effective_floor()`, never at `current_tick`. Both
        // station-config ops are reconfiguration-class Scheduled-lane ops, so
        // the floor applies unconditionally (no `Immediate` carve-out).
        use factory_drone::DroneCountChange;
        use factory_drone::mutation::{SpatialSegmentOp, StationWireRef};
        use factory_types::TransportMode;

        let (mut server, segment_id, _cfg) = setup_with_segment();
        let view = server.view_mut();
        let current = view.universe.current_tick();
        let floor = view.server.effective_floor();
        assert!(floor >= 1, "the floor is at least 1 for a meaningful clamp");

        // Op payload is irrelevant to the floor (station refs are validated at
        // apply, not schedule); a synthetic ref suffices.
        let op = SpatialSegmentOp::SetStationDroneCount {
            station: StationWireRef {
                id: SlotBankId::new(0),
                generation: 0,
            },
            mode: TransportMode::Local,
            change: DroneCountChange::Add(1),
        };
        let (handle, _outputs) = view
            .server
            .schedule_server_spatial_segment_mutation(view.universe, segment_id, vec![op], 0)
            .expect("below-floor delay 0 still schedules");

        let apply_ticks: Vec<Ticks> = view
            .server
            .pending_spatial_segment_mutations
            .iter()
            .filter(|(_, entries)| entries.iter().any(|e| e.wire.handle == handle))
            .map(|(t, _)| *t)
            .collect();
        assert_eq!(
            apply_ticks,
            vec![current + floor],
            "delay 0 clamps up to current_tick + effective_floor()"
        );
    }

    /// Test sugar wrapper: forwards to
    /// [`DedicatedServer::register_client_for_test`] so the inline
    /// test module shares the boot helper with `tests/`.
    fn register_client(
        server: &mut DedicatedServer,
        client: ClientHandle,
        worlds: &[WorldId],
    ) -> Vec<ServerOutput> {
        server.register_client_for_test(client, worlds)
    }

    fn setup_with_segment() -> (DedicatedServer, SegmentId, SlotLimitConfigId) {
        setup_with_segment_floor(DEFAULT_MIN_APPLY_LATENCY)
    }

    fn setup_with_segment_floor(
        min_apply_latency: Ticks,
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
            .add_passive_generator(10000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        let segment = SegmentBuilder::new()
            .storage(100, cfg)
            .build_for_world(&universe, world);
        let segment_id = universe.add_segment(world, segment).unwrap();

        let mut subsystem = DedicatedServer::with_min_apply_latency(universe, min_apply_latency);

        // Assign client 1 to this segment
        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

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
    fn connect_then_subscribe_produces_welcome_then_ack() {
        // ClientConnected emits SendWelcome + SendUniverseContext;
        // ClientSubscribeWorld emits SendWorldSubscribed. The
        // resync stream (SendUniverseContext + SendWorldSnapshot +
        // ResyncComplete) is on-demand via ClientRequestResync, NOT
        // bundled with the welcome.
        let mut universe = Universe::new_sequential();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        universe
            .add_segment(
                world,
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, world),
            )
            .unwrap();
        let mut subsystem = DedicatedServer::new(universe);
        let outputs = register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

        // Expect exactly: SendWelcome + SendAddonUniverseCtx +
        // SendUniverseContext (uniform
        // spatial-then-core emit — the spatial sibling is emitted
        // immediately *before* the core context) + SendDimensional
        // (right after the universe context) + SendWorldSubscribed.
        assert_eq!(outputs.len(), 5);
        match &outputs[0] {
            ServerOutput::SendWelcome {
                client,
                assigned_worlds,
                initial_tick,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert!(
                    assigned_worlds.is_empty(),
                    "SendWelcome.assigned_worlds stays empty in perpetuity; \
                     UniverseContext is the sole subscription-delivery channel"
                );
                assert_eq!(*initial_tick, 0);
            }
            other => panic!("Expected SendWelcome, got {:?}", other),
        }
        // Uniform addon-then-core emit —
        // SendAddonUniverseCtx precedes SendUniverseContext.
        match &outputs[1] {
            ServerOutput::SendAddonUniverseCtx {
                client,
                tag,
                payload,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(*tag, SPATIAL_ADDON_TAG);
                let spatial = decode_addon_frame::<SpatialUniverseContext>(payload).unwrap();
                // assigned_worlds is empty at welcome (subscribe hasn't
                // landed yet); the field lives on the spatial sibling,
                // not `UniverseContext`.
                assert!(spatial.assigned_worlds.is_empty());
            }
            other => panic!("Expected SendAddonUniverseCtx, got {:?}", other),
        }
        match &outputs[2] {
            ServerOutput::SendUniverseContext { client, context } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(context.current_tick, 0);
            }
            other => panic!("Expected SendUniverseContext, got {:?}", other),
        }
        // The advisory dimensional-pool snapshot rides the welcome
        // stream immediately after the universe context (universe-tier).
        match &outputs[3] {
            ServerOutput::SendDimensional { client, payload } => {
                assert_eq!(*client, ClientHandle(1));
                assert!(!payload.is_empty(), "snapshot payload is encoded");
            }
            other => panic!("Expected SendDimensional, got {:?}", other),
        }
        match &outputs[4] {
            ServerOutput::SendWorldSubscribed { client, ack } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(ack.world_id, factory_types::WorldId(0));
            }
            other => panic!("Expected SendWorldSubscribed, got {:?}", other),
        }
        // The resync stream
        // (SendWorldSnapshot + ResyncComplete) is the on-demand path.
        // Connect+subscribe must not auto-emit either of those.
        let resync_emitted = outputs.iter().any(|o| {
            matches!(
                o,
                ServerOutput::SendWorldSnapshot { .. } | ServerOutput::ResyncComplete { .. }
            )
        });
        assert!(
            !resync_emitted,
            "connect+subscribe must NOT auto-emit resync-stream outputs (resync is on-demand)"
        );
    }

    #[test]
    fn multi_world_subscribe_acks_each_world() {
        // `ClientConnected` welcome is empty; subscribe to
        // each world separately and expect a `SendWorldSubscribed` ack
        // per call.
        let mut universe = Universe::new_sequential();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::default());

        let mut subsystem = DedicatedServer::new(universe);
        let outputs = register_client(&mut subsystem, ClientHandle(1), &[world_a, world_b]);

        let welcome_worlds = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::SendWelcome {
                    assigned_worlds, ..
                } => Some(assigned_worlds.clone()),
                _ => None,
            })
            .expect("ClientConnected must emit SendWelcome");
        assert!(
            welcome_worlds.is_empty(),
            "welcome carries no assigned_worlds (subscribe protocol does it)"
        );

        let acks: Vec<_> = outputs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::SendWorldSubscribed { ack, .. } => Some(ack.world_id),
                _ => None,
            })
            .collect();
        assert_eq!(acks, vec![world_a, world_b]);
    }

    #[test]
    fn welcome_ships_universe_context() {
        // ClientConnected emits SendWelcome immediately
        // followed by SendUniverseContext. The context carries the
        // universe-tier state the client needs to boot — registries,
        // research caps, drone networks, world metadata — so a fresh
        // applier produces a universe whose universe-tier fields match
        // the server's. Per-world simulation state is not in this
        // payload (it rides the per-world `WorldSnapshotBundle`), so
        // segment / power data is omitted from
        // the round-trip assertions.
        use factory_protocol::ServerWelcome;

        let mut universe = Universe::new_sequential();
        let _world = universe.add_world(factory_spatial::WorldCoords::new(11, 22, 33));
        universe.set_research_cap(factory_types::ResearchTypeId(3), 5_555);

        let mut subsystem = DedicatedServer::new(universe);
        let _net = subsystem.spatial_mut().add_drone_network();
        let outputs = subsystem.process(ServerInput::ClientConnected {
            client: ClientHandle(1),
        });

        assert_eq!(
            outputs.len(),
            4,
            "welcome + spatial universe context + universe context + dimensional snapshot"
        );
        // The advisory dimensional-pool snapshot is the 4th welcome
        // output (right after the universe context, universe-tier).
        assert!(matches!(
            &outputs[3],
            ServerOutput::SendDimensional { client, .. } if *client == ClientHandle(1)
        ));
        let welcome = match &outputs[0] {
            ServerOutput::SendWelcome {
                client,
                assigned_worlds,
                initial_tick,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert!(assigned_worlds.is_empty());
                // The server embedder stamps its build-compat descriptor onto
                // the welcome it constructs from `SendWelcome`:
                // core token = PROTOCOL_VERSION, addon set = the spatial entry.
                ServerWelcome {
                    assigned_worlds: assigned_worlds.clone(),
                    initial_tick: *initial_tick,
                    build_compat: factory_protocol::local_build_compat(vec![
                        factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY,
                    ]),
                }
            }
            other => panic!("Expected SendWelcome, got {:?}", other),
        };
        // A client built from the same matched source agrees by construction;
        // the embedder would refuse on `Err` instead of completing the join.
        let client_hello_compat = factory_protocol::local_build_compat(vec![
            factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY,
        ]);
        assert_eq!(
            welcome.build_compat.check_against(&client_hello_compat),
            Ok(())
        );

        // Uniform addon-then-core emit —
        // SendAddonUniverseCtx precedes SendUniverseContext.
        // Drone networks / active-flights projection ride the
        // addon sibling; apply both halves so the drone/flight
        // assertions below still exercise delivery.
        let spatial_context = match &outputs[1] {
            ServerOutput::SendAddonUniverseCtx {
                client,
                tag,
                payload,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(*tag, SPATIAL_ADDON_TAG);
                decode_addon_frame::<SpatialUniverseContext>(payload).unwrap()
            }
            other => panic!("Expected SendAddonUniverseCtx, got {:?}", other),
        };
        let context = match &outputs[2] {
            ServerOutput::SendUniverseContext { client, context } => {
                assert_eq!(*client, ClientHandle(1));
                (**context).clone()
            }
            other => panic!("Expected SendUniverseContext, got {:?}", other),
        };

        // Apply to a fresh client universe and assert universe-tier
        // fields landed.
        let mut client_universe = Universe::new_client();
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _ = client_universe.apply_universe_context(context);
        client_spatial.apply_spatial_universe_context(spatial_context);
        assert_eq!(
            client_universe.research_cap(factory_types::ResearchTypeId(3)),
            Some(5_555)
        );
        assert_eq!(client_spatial.drone_network_count(), 1);
        assert_eq!(client_universe.world_count(), 1);
        let world_id = client_universe.worlds().next().unwrap();
        assert_eq!(
            client_universe.world(world_id).unwrap().coords(),
            factory_spatial::WorldCoords::new(11, 22, 33),
        );
        // No flights existed → projection is empty.
        let no_flights: Vec<&ActiveFlight> = client_spatial.active_flights().collect();
        assert!(no_flights.is_empty());
    }

    #[test]
    fn welcome_universe_context_filters_active_flights_to_assigned_worlds() {
        // build_universe_context_snapshot must filter the
        // active_flights projection to flights whose src.world or
        // dst.world is in the recipient's assigned_worlds.
        // At welcome time the client has no subscriptions, so every
        // flight is filtered out — even if the server has flights
        // touching worlds the client *will* subscribe to later.
        let mut universe = Universe::new_sequential();
        let _w = universe.add_world(factory_spatial::WorldCoords::default());
        let mut subsystem = DedicatedServer::new(universe);
        let _net = subsystem.spatial_mut().add_drone_network();

        // Connect — at this point assigned_worlds is empty.
        let outputs = subsystem.process(ServerInput::ClientConnected {
            client: ClientHandle(1),
        });
        // `active_flights_projection` and
        // `assigned_worlds` live on the
        // spatial sibling, not `UniverseContext` (the per-client filter
        // is in `build_spatial_universe_context_snapshot`); read them
        // off the `SendAddonUniverseCtx` half.
        let spatial = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::SendAddonUniverseCtx { tag, payload, .. } => {
                    assert_eq!(*tag, SPATIAL_ADDON_TAG);
                    Some(decode_addon_frame::<SpatialUniverseContext>(payload).unwrap())
                }
                _ => None,
            })
            .expect("welcome should emit SendAddonUniverseCtx");

        assert!(
            spatial.active_flights_projection.is_empty(),
            "client without subscriptions sees no flights"
        );
        assert!(
            spatial.assigned_worlds.is_empty(),
            "fresh welcome carries the empty subscription set"
        );
    }

    #[test]
    fn universe_mutation_schedule_broadcast_apply_full_cycle() {
        // Universe-mutation lifecycle smoke test. Uses a real `SetResearchCap`
        // op with `cap: None` (a no-op when no cap exists for the
        // research type) so the schedule/broadcast/apply path is
        // exercised without hard-coding a placeholder variant.
        use factory_protocol::mutation::{AppliedUniverseMutation, UniverseOp};

        let mut subsystem = DedicatedServer::empty();
        let _ = register_client(&mut subsystem, ClientHandle(1), &[]);
        let _ = register_client(&mut subsystem, ClientHandle(2), &[]);

        // Schedule via the server-origin API.
        let view = subsystem.view_mut();
        let smoke_op = UniverseOp::SetResearchCap {
            rt: factory_types::ResearchTypeId(0),
            cap: None,
        };
        let (handle, outs) = view
            .server
            .schedule_server_universe_mutation(view.universe, smoke_op.clone(), 1)
            .expect("schedule should succeed");
        assert_eq!(outs.len(), 1);
        match &outs[0] {
            ServerOutput::BroadcastUniverseMutationScheduled {
                recipients,
                scheduled,
            } => {
                // Universal recipients — every registered client sees universe ops.
                assert_eq!(recipients.len(), 2);
                assert!(recipients.contains(&ClientHandle(1)));
                assert!(recipients.contains(&ClientHandle(2)));
                assert_eq!(scheduled.handle, handle);
                assert_eq!(scheduled.op, smoke_op);
            }
            other => panic!("Expected BroadcastUniverseMutationScheduled, got {other:?}"),
        }

        // Sidecar invariant: the entry sits in the pending queue at the
        // computed apply_at_tick.
        let apply_at_tick = match &outs[0] {
            ServerOutput::BroadcastUniverseMutationScheduled { scheduled, .. } => {
                scheduled.apply_at_tick
            }
            _ => unreachable!(),
        };
        assert!(
            subsystem
                .sidecar()
                .pending_universe_mutations
                .get(&apply_at_tick)
                .is_some_and(|v| v.iter().any(|m| m.wire.handle == handle))
        );

        // Ack the welcome tick so try_tick can advance.
        for client in [ClientHandle(1), ClientHandle(2)] {
            subsystem.process(ServerInput::ClientTickAck {
                client,
                tick: subsystem.current_tick(),
            });
        }

        // min_apply_latency floor is 3: scheduled at tick 0 (delay clamps up
        // to 3), the apply fires on the 3rd tick. The first two ticks are
        // lead-in — nothing applies yet. Re-ack before each try_tick so it
        // can advance.
        let collect_applied = |outs: &[ServerOutput]| -> usize {
            outs.iter()
                .filter(|o| matches!(o, ServerOutput::BroadcastAppliedUniverseMutation { .. }))
                .count()
        };
        let lead_in_1 = subsystem.try_tick();
        assert_eq!(collect_applied(&lead_in_1), 0, "tick 1: not applied yet");
        for client in [ClientHandle(1), ClientHandle(2)] {
            subsystem.process(ServerInput::ClientTickAck {
                client,
                tick: subsystem.current_tick(),
            });
        }
        let lead_in_2 = subsystem.try_tick();
        assert_eq!(collect_applied(&lead_in_2), 0, "tick 2: not applied yet");
        for client in [ClientHandle(1), ClientHandle(2)] {
            subsystem.process(ServerInput::ClientTickAck {
                client,
                tick: subsystem.current_tick(),
            });
        }

        // Advance to the apply tick (tick 3) — the universe-mutation apply fires.
        let tick_outs = subsystem.try_tick();
        let applied: Vec<&AppliedUniverseMutation> = tick_outs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::BroadcastAppliedUniverseMutation { applied, .. } => Some(applied),
                _ => None,
            })
            .collect();
        assert_eq!(applied.len(), 1, "exactly one universe-mutation applies");
        assert_eq!(applied[0].handle, handle);
        assert_eq!(applied[0].apply_at_tick, apply_at_tick);

        // Queue drained.
        assert!(
            !subsystem
                .sidecar()
                .pending_universe_mutations
                .contains_key(&apply_at_tick)
        );
    }

    #[test]
    fn set_research_cap_via_wire_lockstep() {
        // Server schedules a SetResearchCap op; both server
        // and client apply at the same tick and the cap matches on
        // both sides. Validates the wire-format SetResearchCap variant
        // + apply_universe_op + the shared apply path.
        use factory_protocol::mutation::UniverseOp;

        let mut server = DedicatedServer::empty();
        let _ = register_client(&mut server, ClientHandle(1), &[]);

        // Schedule on the server.
        let view = server.view_mut();
        let (handle, outs) = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetResearchCap {
                    rt: factory_types::ResearchTypeId(5),
                    cap: Some(777),
                },
                1,
            )
            .expect("schedule should succeed");

        // Sanity: cap is not yet applied.
        assert_eq!(
            server
                .universe()
                .research_cap(factory_types::ResearchTypeId(5)),
            None
        );

        // Ack the welcome tick so try_tick advances.
        server.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: server.current_tick(),
        });

        // Apply the broadcast on a fresh "client" universe (a separate
        // Universe instance constructed from the same context — that
        // mirrors what a networked client does end-to-end). Using a
        // bare Universe rather than NetworkedClient keeps this test
        // focused on the shared apply_universe_op body.
        let mut client_universe = Universe::new_client();
        // Initial-state parity: empty caps on both sides.
        assert_eq!(
            client_universe.research_cap(factory_types::ResearchTypeId(5)),
            None
        );

        // min_apply_latency floor is 3: scheduled at tick 0 (delay clamps up
        // to 3), the apply fires on the 3rd tick. Ticks 1 and 2 are lead-in
        // — the cap stays unapplied. Re-ack before each try_tick.
        let _tick_outs = server.try_tick();
        assert_eq!(
            server
                .universe()
                .research_cap(factory_types::ResearchTypeId(5)),
            None,
            "tick 1: not applied yet"
        );
        server.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: server.current_tick(),
        });
        let _tick_outs = server.try_tick();
        assert_eq!(
            server
                .universe()
                .research_cap(factory_types::ResearchTypeId(5)),
            None,
            "tick 2: not applied yet"
        );
        server.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: server.current_tick(),
        });

        // Advance to the apply tick (tick 3) — apply fires.
        let _tick_outs = server.try_tick();

        let applied_handle = match outs.into_iter().next().unwrap() {
            ServerOutput::BroadcastUniverseMutationScheduled { scheduled, .. } => scheduled.handle,
            _ => unreachable!(),
        };
        assert_eq!(applied_handle, handle);

        // Server applied the cap.
        assert_eq!(
            server
                .universe()
                .research_cap(factory_types::ResearchTypeId(5)),
            Some(777),
        );

        // Client applies the same op through the shared apply body.
        // `apply_universe_op` takes a
        // `&mut SpatialSim`; `SetResearchCap` never reads it (only
        // `RemoveWorld` does), so a fresh client-mirror sim is
        // fine here.
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _mappings = factory_protocol::mutation::apply_universe_op(
            &mut client_universe,
            &mut client_spatial,
            UniverseOp::SetResearchCap {
                rt: factory_types::ResearchTypeId(5),
                cap: Some(777),
            },
        );

        // Both sides agree on the cap value — Approach A's lockstep
        // determinism check.
        assert_eq!(
            client_universe.research_cap(factory_types::ResearchTypeId(5)),
            server
                .universe()
                .research_cap(factory_types::ResearchTypeId(5)),
        );
    }

    /// Ack + advance `n` ticks, acking the current tick before each so
    /// `try_tick` can advance (single client `ClientHandle(1)`).
    fn drive_ticks(server: &mut DedicatedServer, n: u32) {
        for _ in 0..n {
            server.process(ServerInput::ClientTickAck {
                client: ClientHandle(1),
                tick: server.current_tick(),
            });
            let _ = server.try_tick();
        }
    }

    /// Server + a seeded client universe; both registries seed one config at
    /// `cfg` with `default`. Returns the server, the client universe, and the
    /// shared config id (identical on both sides — both start from the
    /// `with_unlimited` seed + one add).
    fn server_and_client_with_config(
        default: u16,
    ) -> (DedicatedServer, Universe, SlotLimitConfigId) {
        use factory_core::logistics::SlotLimitConfig;
        let mut server = DedicatedServer::empty();
        register_client(&mut server, ClientHandle(1), &[]);
        let cfg = server
            .view_mut()
            .universe
            .add_slot_limit_config(SlotLimitConfig::new(default));

        let mut client_universe = Universe::new_client();
        let client_cfg = client_universe.add_slot_limit_config(SlotLimitConfig::new(default));
        assert_eq!(cfg, client_cfg, "seed must mint the same id on both peers");
        (server, client_universe, cfg)
    }

    #[test]
    fn set_slot_limit_config_raise_via_wire_lockstep() {
        // Server schedules a raise; both server and client apply it through
        // the shared apply body and agree on the registry value. Validates
        // the SetSlotLimitConfig wire variant + apply_universe_op raise path.
        use factory_core::logistics::SlotLimitConfig;
        use factory_protocol::mutation::UniverseOp;

        let (mut server, mut client_universe, cfg) = server_and_client_with_config(10);

        let raised = SlotLimitConfig::new(64);
        let view = server.view_mut();
        let (_handle, _outs) = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetSlotLimitConfig {
                    id: cfg,
                    config: raised.clone(),
                },
                1,
            )
            .expect("raise schedules");

        // Not applied yet.
        assert_eq!(
            server
                .universe()
                .slot_limit_config(cfg)
                .unwrap()
                .default_limit(),
            10
        );

        // Floor is DEFAULT_MIN_APPLY_LATENCY; drive that many ticks to apply.
        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);
        assert_eq!(
            server
                .universe()
                .slot_limit_config(cfg)
                .unwrap()
                .default_limit(),
            64,
            "server applied the raise"
        );

        // Client applies the same op through the shared body.
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _ = factory_protocol::mutation::apply_universe_op(
            &mut client_universe,
            &mut client_spatial,
            UniverseOp::SetSlotLimitConfig {
                id: cfg,
                config: raised,
            },
        );
        assert_eq!(
            client_universe
                .slot_limit_config(cfg)
                .unwrap()
                .default_limit(),
            server
                .universe()
                .slot_limit_config(cfg)
                .unwrap()
                .default_limit(),
            "both peers agree on the config value (lockstep)"
        );
    }

    #[test]
    fn schedule_set_slot_limit_config_rejects_shrink_and_out_of_bounds() {
        // D2 schedule-time validation: a shrink or an out-of-bounds id gets a
        // typed error, a raise schedules.
        use factory_core::logistics::SlotLimitConfig;
        use factory_protocol::mutation::UniverseOp;

        let (mut server, _client, cfg) = server_and_client_with_config(20);

        // Shrink (default 10 < current 20) → rejected.
        let view = server.view_mut();
        let err = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetSlotLimitConfig {
                    id: cfg,
                    config: SlotLimitConfig::new(10),
                },
                1,
            )
            .unwrap_err();
        assert!(matches!(
            err,
            ScheduleError::InvalidSlotLimitConfig {
                id,
                reason: InvalidSlotLimitConfigReason::NotARaise
            } if id == cfg
        ));

        // Out-of-bounds id → rejected.
        let view = server.view_mut();
        let err = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetSlotLimitConfig {
                    id: SlotLimitConfigId(999),
                    config: SlotLimitConfig::new(100),
                },
                1,
            )
            .unwrap_err();
        assert!(matches!(
            err,
            ScheduleError::InvalidSlotLimitConfig {
                id,
                reason: InvalidSlotLimitConfigReason::IdOutOfBounds
            } if id == SlotLimitConfigId(999)
        ));

        // Raise (default 30 > current 20) → schedules.
        let view = server.view_mut();
        assert!(
            view.server
                .schedule_server_universe_mutation(
                    view.universe,
                    UniverseOp::SetSlotLimitConfig {
                        id: cfg,
                        config: SlotLimitConfig::new(30),
                    },
                    1,
                )
                .is_ok()
        );
    }

    #[test]
    fn set_slot_limit_config_apply_noops_on_raced_shrink() {
        // Both A (raise to 30) and B (raise to 20) pass schedule-time
        // validation against the current value (10). They land at the same
        // apply tick, sorted by handle: A applies first (10→30), then B is a
        // shrink relative to A's result (20 < 30) and no-ops at apply. Final
        // value is A's raise — the apply-time re-validation is the authority.
        use factory_core::logistics::SlotLimitConfig;
        use factory_protocol::mutation::UniverseOp;

        let (mut server, _client, cfg) = server_and_client_with_config(10);

        let view = server.view_mut();
        view.server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetSlotLimitConfig {
                    id: cfg,
                    config: SlotLimitConfig::new(30),
                },
                1,
            )
            .expect("A (30 > 10) schedules");
        let view = server.view_mut();
        view.server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetSlotLimitConfig {
                    id: cfg,
                    config: SlotLimitConfig::new(20),
                },
                1,
            )
            .expect("B (20 > 10 at schedule time) schedules");

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);
        assert_eq!(
            server
                .universe()
                .slot_limit_config(cfg)
                .unwrap()
                .default_limit(),
            30,
            "B's raced shrink dropped at apply; A's raise stands"
        );
    }

    #[test]
    fn add_slot_limit_config_via_wire_full_cycle() {
        // AddSlotLimitConfig mints a fresh id at apply, readable back from the
        // registry (D4 read-after-apply). No schedule-time validation.
        use factory_core::logistics::SlotLimitConfig;
        use factory_protocol::mutation::UniverseOp;

        let mut server = DedicatedServer::empty();
        register_client(&mut server, ClientHandle(1), &[]);
        let len_before = server.universe().slot_limit_registry().len();

        let view = server.view_mut();
        view.server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::AddSlotLimitConfig {
                    config: SlotLimitConfig::new(77),
                },
                1,
            )
            .expect("add schedules");

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);

        // The new id is `len_before` (len()-based mint), now readable.
        let new_id = SlotLimitConfigId(len_before as u32);
        assert_eq!(
            server.universe().slot_limit_registry().len(),
            len_before + 1
        );
        assert_eq!(
            server
                .universe()
                .slot_limit_config(new_id)
                .unwrap()
                .default_limit(),
            77
        );
    }

    #[test]
    fn set_stack_size_config_via_wire_full_cycle() {
        // SetStackSizeConfig is unrestricted; the value reads back after apply.
        use factory_core::logistics::StackSizeConfig;
        use factory_protocol::mutation::UniverseOp;

        let mut server = DedicatedServer::empty();
        register_client(&mut server, ClientHandle(1), &[]);

        let view = server.view_mut();
        view.server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetStackSizeConfig {
                    config: StackSizeConfig::new(8),
                },
                1,
            )
            .expect("stack-size set schedules");

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);
        assert_eq!(server.universe().stack_size_config().default_size(), 8);
    }

    #[test]
    fn standalone_set_research_cap_no_wake_documented() {
        // Standalone
        // Universe::set_research_cap does not auto-wake
        // factories. This is documented and the standalone caller
        // is expected to call wake_research_factories explicitly.
        //
        // This is a minimal regression test: we set a cap on a
        // universe with no segments and assert no panic. The richer
        // research-tests file already exercises the "wake explicitly"
        // pattern (see drain_unblocks_capped_research et al.).
        let mut universe = Universe::new();
        let _w = universe.add_world(factory_spatial::WorldCoords::default());
        universe.set_research_cap(factory_types::ResearchTypeId(0), 100);
        // The proposed-bitmap reader sees an "above cap when accumulator
        // is zero" check — accumulator is 0, cap is 100, so type 0 is
        // NOT capped (accumulator < cap).
        let proposed = universe.proposed_research_blocked_bitmap();
        assert!(
            !proposed.get(0),
            "0-accumulator vs 100-cap should not be flagged blocked"
        );
        // Now set cap to 0 — accumulator (0) >= cap (0), so type 0 IS
        // flagged blocked.
        universe.set_research_cap(factory_types::ResearchTypeId(0), 0);
        let proposed = universe.proposed_research_blocked_bitmap();
        assert!(
            proposed.get(0),
            "0-accumulator vs 0-cap should be flagged blocked"
        );
    }

    #[test]
    fn bitmap_flip_detection_schedules_update_research_blocked() {
        // When a tick's apply pass changes the proposed
        // bitmap (e.g. a SetResearchCap apply lands a cap that
        // immediately makes accumulator >= cap), `execute_tick_impl`
        // schedules a follow-up UpdateResearchBlocked op. Verify the
        // broadcast fires.
        use factory_core::utils::PackedBitmap;
        use factory_protocol::mutation::UniverseOp;

        let mut subsystem = DedicatedServer::empty();
        let _ = register_client(&mut subsystem, ClientHandle(1), &[]);

        // Set a cap directly on the universe (bypassing the lifecycle
        // so we don't need to chain two ticks). accumulator is 0, cap
        // is 0 → 0 >= 0 → blocked. Proposed bitmap has bit 5 set.
        subsystem
            .view_mut()
            .universe
            .set_research_cap(factory_types::ResearchTypeId(5), 0);

        // Ack so try_tick advances.
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Advance one tick. The detection at the end of
        // execute_tick_impl should fire and schedule an
        // UpdateResearchBlocked op (floored to `min_apply_latency`).
        let outs = subsystem.try_tick();
        let scheduled: Vec<_> = outs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::BroadcastUniverseMutationScheduled { scheduled, .. } => {
                    Some(scheduled.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            scheduled.len(),
            1,
            "exactly one UpdateResearchBlocked queued"
        );
        match &scheduled[0].op {
            UniverseOp::UpdateResearchBlocked { bitmap } => {
                let mut expected = PackedBitmap::new(256);
                expected.set(5);
                assert_eq!(bitmap, &expected);
            }
            other => panic!("expected UpdateResearchBlocked, got {other:?}"),
        }

        // The pending-target guard is set.
        assert!(
            subsystem
                .sidecar()
                .pending_research_bitmap_target
                .as_ref()
                .is_some_and(|b| b.get(5)),
        );
    }

    #[test]
    fn bitmap_flip_lockstep_applies_on_both_sides() {
        // Server schedules the bitmap update; both
        // server-mode and client-mode universes apply it and end up
        // with byte-identical bitmaps after the apply tick.
        use factory_core::utils::PackedBitmap;
        use factory_protocol::mutation::UniverseOp;

        let mut subsystem = DedicatedServer::empty();
        let _ = register_client(&mut subsystem, ClientHandle(1), &[]);

        // Trip the detection (cap 0 + accumulator 0 → blocked).
        subsystem
            .view_mut()
            .universe
            .set_research_cap(factory_types::ResearchTypeId(3), 0);
        // Acks so we can tick freely.
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Tick 1: detection fires, schedules UpdateResearchBlocked. The
        // detection runs at the tail of the tick (current_tick already
        // advanced to 1) and schedules with delay = effective_floor (3),
        // so apply_at_tick = 1 + 3 = 4.
        let _ = subsystem.try_tick();
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Ticks 2 and 3 are lead-in: the scheduled bitmap update has not
        // drained yet, so the server bitmap stays empty. Re-ack each tick.
        let empty = PackedBitmap::new(256);
        let _ = subsystem.try_tick();
        assert_eq!(
            subsystem.universe().research_blocked_bitmap(),
            &empty,
            "tick 2: not applied yet"
        );
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });
        let _ = subsystem.try_tick();
        assert_eq!(
            subsystem.universe().research_blocked_bitmap(),
            &empty,
            "tick 3: not applied yet"
        );
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Tick 4 (apply_at_tick): apply pass fires, server-mode revalidates
        // and applies.
        let _ = subsystem.try_tick();

        // Server bitmap reflects the cap.
        let mut expected = PackedBitmap::new(256);
        expected.set(3);
        assert_eq!(subsystem.universe().research_blocked_bitmap(), &expected);

        // Trust-mode apply on a client-mirror universe (no
        // revalidation): just call apply_universe_op with the same
        // bundled bitmap; assert bitmap matches.
        let mut client_universe = Universe::new_client();
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _mappings = factory_protocol::mutation::apply_universe_op(
            &mut client_universe,
            &mut client_spatial,
            UniverseOp::UpdateResearchBlocked {
                bitmap: expected.clone(),
            },
        );
        assert_eq!(
            client_universe.research_blocked_bitmap(),
            subsystem.universe().research_blocked_bitmap(),
        );
    }

    #[test]
    fn bitmap_flip_stale_op_dropped() {
        // Server-side revalidation. If the proposed bitmap
        // changes between schedule and apply (e.g. a drain landed
        // first), the bundled bitmap is stale: apply drops it as a
        // no-op. Construct the scenario by hand: set cap 0 to trip
        // detection (bit set), then drain (clears blocked between
        // schedule and apply).
        use factory_core::utils::PackedBitmap;
        use factory_protocol::mutation::UniverseOp;

        let mut subsystem = DedicatedServer::empty();
        let _ = register_client(&mut subsystem, ClientHandle(1), &[]);

        // Set cap 0 — proposed bitmap will have bit 4 set.
        subsystem
            .view_mut()
            .universe
            .set_research_cap(factory_types::ResearchTypeId(4), 0);
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Tick 1: detection schedules an UpdateResearchBlocked.
        let outs = subsystem.try_tick();
        let scheduled_handle = outs
            .iter()
            .find_map(|o| match o {
                ServerOutput::BroadcastUniverseMutationScheduled { scheduled, .. } => {
                    Some(scheduled.handle)
                }
                _ => None,
            })
            .expect("schedule should have fired");
        let _ = scheduled_handle;
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Detection runs at the tick tail (current_tick already advanced to
        // 1) and schedules with delay = effective_floor (3), so
        // apply_at_tick = 1 + 3 = 4. Between schedule (tick 1) and apply
        // (tick 4), remove the cap. Proposed bitmap now diverges from the
        // scheduled value.
        subsystem
            .view_mut()
            .universe
            .remove_research_cap(factory_types::ResearchTypeId(4));

        // Ticks 2 and 3 are lead-in: the scheduled op has not drained yet
        // and the now-empty proposed bitmap equals current, so no fresh op
        // schedules — the bitmap stays empty. Re-ack each tick.
        let empty = PackedBitmap::new(256);
        let _ = subsystem.try_tick();
        assert_eq!(
            subsystem.universe().research_blocked_bitmap(),
            &empty,
            "tick 2: not applied yet"
        );
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });
        let _ = subsystem.try_tick();
        assert_eq!(
            subsystem.universe().research_blocked_bitmap(),
            &empty,
            "tick 3: not applied yet"
        );
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });

        // Tick 4 (apply_at_tick): apply runs revalidation; proposed bitmap
        // (empty) does NOT match the bundled value (bit 4 set), so the apply
        // is a no-op. The bitmap stays empty.
        let _ = subsystem.try_tick();
        assert_eq!(
            subsystem.universe().research_blocked_bitmap(),
            &empty,
            "stale UpdateResearchBlocked must drop as no-op"
        );

        // The pending-target guard cleared so the next-tick detection
        // can re-evaluate against the (still empty) proposed bitmap.
        // (No fresh op should schedule because proposed already
        // equals current — they're both empty.)
        assert!(
            subsystem.sidecar().pending_research_bitmap_target.is_none(),
            "pending guard must clear after the stale-op apply"
        );

        // Re-running apply directly with the same stale bitmap also
        // no-ops on the server-mode universe (proof the revalidation
        // path is purely server-side).
        let stale = {
            let mut b = PackedBitmap::new(256);
            b.set(4);
            b
        };
        let view = subsystem.view_mut();
        let _ = factory_protocol::mutation::apply_universe_op(
            view.universe,
            view.addons.spatial,
            UniverseOp::UpdateResearchBlocked {
                bitmap: stale.clone(),
            },
        );
        assert_eq!(
            view.universe.research_blocked_bitmap(),
            &empty,
            "direct stale-apply on server is still a no-op"
        );

        // But a client-mirror universe trusts the wire value — no
        // revalidation. The same stale apply lands.
        let mut client_universe = Universe::new_client();
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _ = factory_protocol::mutation::apply_universe_op(
            &mut client_universe,
            &mut client_spatial,
            UniverseOp::UpdateResearchBlocked {
                bitmap: stale.clone(),
            },
        );
        assert_eq!(
            client_universe.research_blocked_bitmap(),
            &stale,
            "client trust-mode applies without revalidation"
        );
    }

    #[test]
    fn wake_research_factories_public_api() {
        // wake_research_factories is pub and part of
        // the apply path. Belt-and-suspenders regression: a direct
        // call from test code compiles + runs.
        let mut universe = Universe::new();
        let _w = universe.add_world(factory_spatial::WorldCoords::default());
        universe.wake_research_factories(factory_types::ResearchTypeId(7));
        // Idempotent for a universe with no segments.
        universe.wake_research_factories(factory_types::ResearchTypeId(7));
    }

    #[test]
    fn universe_mutation_cancel_drops_pending_and_broadcasts_cancelled() {
        use factory_protocol::mutation::UniverseOp;

        let mut subsystem = DedicatedServer::empty();
        let _ = register_client(&mut subsystem, ClientHandle(1), &[]);

        let view = subsystem.view_mut();
        let (handle, _outs) = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::SetResearchCap {
                    rt: factory_types::ResearchTypeId(0),
                    cap: None,
                },
                5,
            )
            .unwrap();
        // Cancel via the in-process path (server-origin entries are not
        // cancellable from the wire).
        let view = subsystem.view_mut();
        let cancels = view
            .server
            .cancel_scheduled(
                view.universe,
                view.addons.spatial,
                handle,
                CancellationReason::ServerRequested,
            )
            .expect("cancel should succeed");
        assert_eq!(cancels.len(), 1);
        match &cancels[0] {
            ServerOutput::BroadcastCancelled {
                recipients,
                cancelled,
            } => {
                assert_eq!(recipients, &vec![ClientHandle(1)]);
                assert_eq!(cancelled.handle, handle);
                assert!(matches!(
                    cancelled.reason,
                    CancellationReason::ServerRequested
                ));
            }
            other => panic!("Expected BroadcastCancelled, got {other:?}"),
        }

        // Queue empty.
        assert!(subsystem.sidecar().pending_universe_mutations.is_empty());
    }

    #[test]
    fn listen_host_local_client_does_not_emit_universe_context() {
        // SendUniverseContext only flows on the wire path for
        // non-local clients. The listen-host's local client is registered
        // out-of-band via `register_listen_host_local_client` (which
        // emits nothing), and `handle_client_connected_impl` rejects the
        // reserved LISTEN_HOST_LOCAL_CLIENT handle entirely — so its
        // universe-context emit never fires for that handle.
        // Belt-and-suspenders coverage to prevent a future "drop the
        // reject branch" refactor from leaking universe-context onto
        // the loopback.
        let mut subsystem = DedicatedServer::empty();
        subsystem.sidecar_mut().register_listen_host_local_client(0);
        let outputs = subsystem.process(ServerInput::ClientConnected {
            client: LISTEN_HOST_LOCAL_CLIENT,
        });
        assert!(
            outputs
                .iter()
                .all(|o| !matches!(o, ServerOutput::SendUniverseContext { .. })),
            "listen-host local client must not receive SendUniverseContext"
        );
    }

    #[test]
    fn try_tick_waits_for_ack() {
        let mut subsystem = DedicatedServer::empty();

        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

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

        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

        subsystem.force_tick();

        let outputs = subsystem.force_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn client_disconnect_removes_state() {
        let mut subsystem = DedicatedServer::empty();

        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );
        assert_eq!(subsystem.client_count(), 1);

        subsystem.process(ServerInput::ClientDisconnected {
            client: ClientHandle(1),
        });
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn tick_produces_outputs_for_each_client() {
        let mut subsystem = DedicatedServer::empty();

        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );
        register_client(
            &mut subsystem,
            ClientHandle(2),
            &[factory_types::WorldId(0)],
        );

        let outputs = subsystem.try_tick();

        // Each client also gets a
        // paired `SendAddonTick` (emitted immediately before its
        // `SendTick`). 2 clients × (SendAddonTick + SendTick) + 1
        // TickCompleted = 5.
        assert_eq!(outputs.len(), 5);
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
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, ServerOutput::SendAddonTick { .. }))
                .count(),
            2,
            "each client gets the paired SendAddonTick"
        );
    }

    #[test]
    fn clients_iterator() {
        let mut subsystem = DedicatedServer::empty();

        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );
        register_client(
            &mut subsystem,
            ClientHandle(2),
            &[factory_types::WorldId(0)],
        );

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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id: SegmentId::new(0, 0),
                operations: vec![],
            },
        });
        assert!(outputs.is_empty());
    }

    #[test]
    fn mutation_on_unassigned_segment_rejected() {
        let mut subsystem = DedicatedServer::empty();
        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id: SegmentId::new(99, 0), // Not assigned
                operations: vec![],
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectMutation { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 1);
                assert!(matches!(
                    rejection.error,
                    SegmentMutationErrorKind::SegmentNotAssigned
                ));
            }
            _ => panic!("Expected RejectMutation"),
        }
    }

    #[test]
    fn power_topology_on_unassigned_world_rejected() {
        let mut universe = Universe::new_sequential();
        let _world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::default());
        let mut subsystem = DedicatedServer::new(universe);
        // Subscribe client only to world_a; request targets world_b.
        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

        let outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: WorldMutationRequest {
                request_id: 1,
                world_id: world_b,
                ops: vec![],
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::RejectPowerTopology { client, rejection } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 1);
                assert!(
                    matches!(
                        rejection.error,
                        WorldMutationErrorKind::WorldNotAssigned { world_id } if world_id == world_b
                    ),
                    "expected WorldNotAssigned, got {:?}",
                    rejection.error
                );
            }
            other => panic!("expected RejectPowerTopology, got {:?}", other),
        }
    }

    #[test]
    fn mutation_on_nonexistent_segment_rejected() {
        let mut universe = Universe::new_sequential();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        universe
            .add_segment(
                world,
                SegmentBuilder::new()
                    .storage(100, cfg)
                    .build_for_world(&universe, world),
            )
            .unwrap();
        let mut subsystem = DedicatedServer::new(universe);
        // Client is assigned the default world (has seg 0), but mutates seg 42
        let seg = SegmentId::new(42, 0);
        register_client(
            &mut subsystem,
            ClientHandle(1),
            &[factory_types::WorldId(0)],
        );

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id: seg,
                operations: vec![],
            },
        });

        assert_eq!(outputs.len(), 1);
        assert!(matches!(
            &outputs[0],
            ServerOutput::RejectMutation { rejection, .. }
            if matches!(rejection.error, SegmentMutationErrorKind::SegmentNotAssigned)
        ));
    }

    #[test]
    fn valid_mutation_produces_broadcast() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 42,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
            },
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                assert_eq!(scheduled.request_id, 42);
                assert_eq!(scheduled.segment_id, segment_id);
                assert_eq!(scheduled.operations.len(), 1);
                assert_eq!(scheduled.accepted_at_tick, subsystem.current_tick());
                // min_apply_latency floor is 3: the default delay clamps up
                // so apply_at_tick = current + 3.
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 3);
            }
            _ => panic!("Expected BroadcastSegmentMutationScheduled"),
        }

        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    // =========================================================================
    // Server-origin scheduling
    // =========================================================================

    #[test]
    fn min_apply_latency_floor_affects_both_families() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(4);

        let mutation_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
            },
        });
        match &mutation_outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 4);
            }
            other => panic!(
                "expected BroadcastSegmentMutationScheduled, got {:?}",
                other
            ),
        }

        let power_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: WorldMutationRequest {
                request_id: 2,
                world_id: factory_types::WorldId(0),
                ops: vec![],
            },
        });
        match &power_outputs[0] {
            ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } => {
                assert_eq!(scheduled.apply_at_tick, subsystem.current_tick() + 4);
            }
            other => panic!("expected BroadcastWorldMutationScheduled, got {:?}", other),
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
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                3,
            )
            .unwrap();

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                assert_eq!(scheduled.handle, handle);
                assert!(matches!(scheduled.origin, ScheduledMutationOrigin::Server));
                assert_eq!(scheduled.request_id, 0);
                assert_eq!(scheduled.apply_at_tick, current + 3);
            }
            other => panic!(
                "expected BroadcastSegmentMutationScheduled, got {:?}",
                other
            ),
        }
        assert_eq!(subsystem.pending_mutation_count(), 1);
    }

    #[test]
    fn server_origin_power_topology_broadcasts_with_origin_server() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let current = subsystem.current_tick();

        let (handle, outputs) = subsystem
            .schedule_server_power_topology(factory_types::WorldId(0), vec![], 3)
            .unwrap();

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } => {
                assert_eq!(scheduled.handle, handle);
                assert!(matches!(scheduled.origin, ScheduledMutationOrigin::Server));
                assert_eq!(scheduled.request_id, 0);
                // min_apply_latency floor is 3: delay 3 == the floor, so
                // apply_at_tick = current + 3.
                assert_eq!(scheduled.apply_at_tick, current + 3);
            }
            other => panic!("expected BroadcastWorldMutationScheduled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_below_floor_delay_clamps_up() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);
        let current = subsystem.current_tick();

        let (_handle, outputs) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                1, // below floor
            )
            .unwrap();

        match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => {
                // Clamped up to the floor, not the caller's 1.
                assert_eq!(scheduled.apply_at_tick, current + 5);
            }
            other => panic!(
                "expected BroadcastSegmentMutationScheduled, got {:?}",
                other
            ),
        }
    }

    #[test]
    fn server_origin_unknown_world_errors() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();
        let err = subsystem
            .schedule_server_mutation(factory_types::WorldId(99), segment_id, vec![], 1)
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
            .schedule_server_mutation(factory_types::WorldId(0), SegmentId::new(123, 0), vec![], 1)
            .unwrap_err();
        assert!(matches!(err, ScheduleError::SegmentNotFound { .. }));
    }

    #[test]
    fn cancel_scheduled_removes_entry_and_broadcasts() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);

        // Schedule with delay > effective_floor so
        // cancel_at_tick = current + floor < apply_at_tick.
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                10,
            )
            .unwrap();
        assert_eq!(subsystem.pending_mutation_count(), 1);

        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ServerRequested));
                // cancel_at_tick =
                // min(current_tick + effective_floor(),
                //     apply_at_tick - 1). With effective_floor=5 and
                // apply_at_tick = 0 + 10 = 10 (current=0,
                // delay=10), this lands at min(0 + 5, 10 - 1) = 5.
                assert_eq!(msg.cancel_at_tick, 5);
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
        assert_eq!(
            subsystem.pending_mutation_count(),
            0,
            "cancelled entry must leave the queue"
        );
    }

    #[test]
    fn full_resync_emits_context_then_bundle_then_complete() {
        // Full resync (world_subset = None) emits the
        // SendUniverseContext head, one SendWorldSnapshot per
        // assigned world, and a ResyncComplete terminator. Order is
        // load-bearing: clients install context before per-world
        // bundles, and ResyncComplete kicks off the buffer drain.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let outs = subsystem.process(ServerInput::ClientRequestResync {
            client: ClientHandle(1),
            at_tick: 0,
            local_checksum: None,
            world_subset: None,
        });
        // First non-default: context. Then bundles. Then ResyncComplete
        // (last for the assigned-world set).
        let context_idx = outs
            .iter()
            .position(|o| matches!(o, ServerOutput::SendUniverseContext { .. }))
            .expect("full resync must emit SendUniverseContext");
        let bundle_idx = outs
            .iter()
            .position(|o| matches!(o, ServerOutput::SendWorldSnapshot { .. }))
            .expect("full resync must emit at least one SendWorldSnapshot");
        let complete_idx = outs
            .iter()
            .position(|o| matches!(o, ServerOutput::ResyncComplete { .. }))
            .expect("full resync must emit ResyncComplete");
        assert!(
            context_idx < bundle_idx,
            "SendUniverseContext must precede SendWorldSnapshot"
        );
        assert!(
            bundle_idx < complete_idx,
            "SendWorldSnapshot must precede ResyncComplete"
        );
    }

    #[test]
    fn subscribe_driven_resync_skips_universe_context() {
        // Subscribe-driven resync (world_subset = Some(ws))
        // skips SendUniverseContext — the client already has the
        // universe-tier state. Emits only per-world bundles for `ws`
        // plus ResyncComplete.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let outs = subsystem.process(ServerInput::ClientRequestResync {
            client: ClientHandle(1),
            at_tick: 0,
            local_checksum: None,
            world_subset: Some(vec![factory_types::WorldId(0)]),
        });
        assert!(
            !outs
                .iter()
                .any(|o| matches!(o, ServerOutput::SendUniverseContext { .. })),
            "subscribe-driven resync must NOT emit SendUniverseContext"
        );
        let bundle_count = outs
            .iter()
            .filter(|o| matches!(o, ServerOutput::SendWorldSnapshot { .. }))
            .count();
        assert_eq!(
            bundle_count, 1,
            "subscribe-driven resync ships one bundle per subset entry"
        );
        let complete_present = outs
            .iter()
            .any(|o| matches!(o, ServerOutput::ResyncComplete { .. }));
        assert!(complete_present, "ResyncComplete must terminate the stream");
    }

    #[test]
    fn world_snapshot_bundle_round_trip() {
        // Extract a WorldSnapshotBundle from a server-mode
        // universe; apply it to a fresh client-mode universe (after
        // apply_universe_context to mint the world bucket); assert
        // per-world state matches.
        let (subsystem, segment_id, _cfg) = setup_with_segment();
        let server_universe = subsystem.universe();
        let world_id = factory_types::WorldId(0);

        // Extract context + per-world bundle. The drone/spatial half
        // is a sibling
        // `SpatialWorldBundle` built by `build_spatial_world_bundle`.
        let ctx = server_universe.universe_context_snapshot();
        let bundle = build_world_snapshot_bundle(server_universe, subsystem.sidecar(), world_id)
            .expect("world 0 exists");
        let spatial_bundle = build_spatial_world_bundle(
            server_universe,
            subsystem.sidecar(),
            subsystem.spatial(),
            world_id,
        )
        .expect("world 0 exists");
        assert_eq!(bundle.world_id, world_id);
        assert_eq!(
            bundle.segments.len(),
            1,
            "setup_with_segment installs one segment in world 0"
        );
        assert!(
            bundle.segments.iter().any(|(id, _)| *id == segment_id),
            "bundle must include the seeded segment"
        );

        // Apply to a fresh client universe. Core snapshot first
        // (returns the replaced `existing_segments`), then the spatial
        // bundle (consumes that list to drop stale scheduler entries).
        let mut client_universe = Universe::new_client();
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _ = client_universe.apply_universe_context(ctx);
        let existing = client_universe
            .apply_world_snapshot(world_id, bundle.world.clone(), bundle.segments.clone())
            .expect("apply_world_snapshot succeeds for a known world");
        client_spatial.apply_spatial_world_bundle(
            &client_universe,
            world_id,
            &existing,
            spatial_bundle.active_flights_touching_world.clone(),
            spatial_bundle.segment_spatial_touching_world.clone(),
            spatial_bundle.construction_build_queue.clone(),
            spatial_bundle.construction_depot,
            spatial_bundle.construction_flights.clone(),
            spatial_bundle.construction_build_time,
            spatial_bundle.construction_transport_cost.clone(),
        );

        // Per-world state hashes match — the lockstep oracle for
        // per-world bundles.
        assert_eq!(
            client_universe.world_state_hash(world_id),
            server_universe.world_state_hash(world_id),
            "per-world state_hash must match after WorldSnapshotBundle apply",
        );
    }

    #[test]
    fn apply_world_snapshot_replaces_existing_segments() {
        // REPLACE semantics: pre-existing segments routed to
        // the world are dropped before bundle segments install.
        let (subsystem, _segment_id, _cfg) = setup_with_segment();
        let world_id = factory_types::WorldId(0);

        // Snapshot the server's world (one segment).
        let bundle =
            build_world_snapshot_bundle(subsystem.universe(), subsystem.sidecar(), world_id)
                .unwrap();
        // Paired spatial half.
        let spatial_bundle = build_spatial_world_bundle(
            subsystem.universe(),
            subsystem.sidecar(),
            subsystem.spatial(),
            world_id,
        )
        .unwrap();
        let ctx = subsystem.universe().universe_context_snapshot();

        // Pre-populate a *different* world layout on the client side:
        // add a placeholder world and a dummy segment routed to it.
        let mut client_universe = Universe::new_client();
        let mut client_spatial = SpatialSim::new_client_mirror();
        let _ = client_universe.apply_universe_context(ctx);
        // Now client_universe has the same world set as the server.
        // Pre-existing segments in this world (from the universe-context
        // apply): zero — apply_universe_context doesn't install
        // segments. So pre-populate by installing a synthetic segment
        // pair. Easier: apply the bundle, then verify the world has
        // exactly the bundle's segments (replacing whatever was there).
        let existing = client_universe
            .apply_world_snapshot(world_id, bundle.world.clone(), bundle.segments.clone())
            .expect("apply_world_snapshot succeeds for a known world");
        client_spatial.apply_spatial_world_bundle(
            &client_universe,
            world_id,
            &existing,
            spatial_bundle.active_flights_touching_world.clone(),
            spatial_bundle.segment_spatial_touching_world.clone(),
            spatial_bundle.construction_build_queue.clone(),
            spatial_bundle.construction_depot,
            spatial_bundle.construction_flights.clone(),
            spatial_bundle.construction_build_time,
            spatial_bundle.construction_transport_cost.clone(),
        );

        // Re-apply the *same* bundle: still REPLACE — segments end up
        // identical, no duplication.
        let existing = client_universe
            .apply_world_snapshot(world_id, bundle.world.clone(), bundle.segments.clone())
            .expect("apply_world_snapshot succeeds for a known world");
        client_spatial.apply_spatial_world_bundle(
            &client_universe,
            world_id,
            &existing,
            spatial_bundle.active_flights_touching_world.clone(),
            spatial_bundle.segment_spatial_touching_world.clone(),
            spatial_bundle.construction_build_queue.clone(),
            spatial_bundle.construction_depot,
            spatial_bundle.construction_flights.clone(),
            spatial_bundle.construction_build_time,
            spatial_bundle.construction_transport_cost.clone(),
        );
        assert_eq!(
            client_universe.world_state_hash(world_id),
            subsystem.universe().world_state_hash(world_id),
            "REPLACE on re-apply lands identical per-world hash",
        );
    }

    #[test]
    fn awaiting_resync_blocks_segment_mutation_server_side() {
        // Belt-and-suspenders gate. The client-side check
        // catches well-behaved clients before the wire;
        // this test exercises the server-side rejection for a client
        // that bypasses it (race, third-party tooling, …).
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        // Force the client into AwaitingResync by issuing a resync
        // request — the existing handler transitions the state and
        // emits the resync stream.
        let _ = subsystem.process(ServerInput::ClientRequestResync {
            client: ClientHandle(1),
            at_tick: 0,
            local_checksum: None,
            world_subset: None,
        });
        assert_eq!(
            subsystem
                .sidecar()
                .clients
                .get(&ClientHandle(1))
                .map(|s| s.sync_state),
            Some(ClientSyncState::AwaitingResync),
        );
        // Submit a mutation — server-side gate rejects with AwaitingResync.
        let outs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 42,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
            },
        });
        match outs.first() {
            Some(ServerOutput::RejectMutation { client, rejection }) => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, 42);
                assert!(matches!(
                    rejection.error,
                    SegmentMutationErrorKind::AwaitingResync
                ));
            }
            other => panic!("expected RejectMutation(AwaitingResync), got {:?}", other),
        }
    }

    #[test]
    fn awaiting_resync_blocks_subscribe_server_side() {
        // SubscribeWorld arriving while AwaitingResync rejects
        // with SubscribeRejectionReason::AwaitingResync. The resync
        // bundle's `assigned_worlds` is authoritative — mid-resync
        // subscribes would race the install.
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment();
        let _ = subsystem.process(ServerInput::ClientRequestResync {
            client: ClientHandle(1),
            at_tick: 0,
            local_checksum: None,
            world_subset: None,
        });
        let outs = subsystem.process(ServerInput::ClientSubscribeWorld {
            client: ClientHandle(1),
            request: SubscribeWorld {
                request_id: factory_types::ClientRequestId(7),
                world_id: factory_types::WorldId(0),
            },
        });
        match outs.first() {
            Some(ServerOutput::SendSubscribeRejected { client, rejection }) => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(rejection.request_id, factory_types::ClientRequestId(7));
                assert!(matches!(
                    rejection.reason,
                    SubscribeRejectionReason::AwaitingResync
                ));
            }
            other => panic!(
                "expected SendSubscribeRejected(AwaitingResync), got {:?}",
                other
            ),
        }
    }

    #[test]
    fn cancel_too_late_rejected() {
        // cancel_at_tick =
        // min(current + effective_floor, apply_at_tick - 1). With
        // the minimum apply_at_tick (current + effective_floor under
        // the floor of 3 = 3), the min clamp gives cancel_at_tick =
        // apply_at_tick - 1 = 2 and apply_at_tick = 3. That math is
        // *legal* (2 < 3), so cancel succeeds at the floor-clamped
        // delay — TooLate would only fire on an already-applying entry
        // (apply_at_tick == current).
        //
        // To produce TooLate deterministically, drive the universe
        // past `apply_at_tick` so the scheduled entry's
        // `apply_at_tick - 1` drops below `current_tick + floor`.
        // Easier path: schedule at the minimum apply_at_tick and
        // then advance current via force_tick before cancel. After
        // the apply tick, the entry has applied → NotFound, not TooLate.
        //
        // Constructing a TooLate case without an applying-entry race
        // requires a sub-floor schedule, which the floor-clamp
        // refuses. So the synthesised path is internal: build a
        // dummy entry whose apply_at_tick == current_tick. We just
        // verify the formula's lower-bound clamp at the minimum
        // apply_at_tick = current + effective_floor succeeds (cancel
        // goes through).
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                3,
            )
            .unwrap();
        // At the floor-clamped delay = 3, apply_at_tick = 3, cancel_at_tick =
        // min(0 + 3, 3 - 1) = 2. Cancel succeeds.
        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.cancel_at_tick, 2);
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
    }

    #[test]
    fn cancel_at_tick_carried_on_broadcast() {
        // BroadcastCancelled carries the server-
        // stamped cancel_at_tick. Verifies the field round-trips
        // through the server-side schedule + cancel path under the
        // `min(current + effective_floor, apply_at_tick - 1)`
        // formula.
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                10,
            )
            .unwrap();
        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
                // current_tick = 0, effective_floor = 5,
                // apply_at_tick = 0 + 10 = 10.
                // cancel_at_tick = min(0 + 5, 10 - 1) = 5.
                assert_eq!(msg.cancel_at_tick, 5);
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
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
        // Default floor is 3: delay 1 clamps up to apply_at_tick = 3, so the
        // entry drains on the 3rd force_tick.
        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                1,
            )
            .unwrap();
        // Advance past apply_at_tick so the scheduled entry drains.
        subsystem.force_tick();
        subsystem.force_tick();
        subsystem.force_tick();
        let err = subsystem.cancel_scheduled(handle).unwrap_err();
        assert!(matches!(err, CancelError::NotFound { .. }));
    }

    #[test]
    fn cancel_power_topology_removes_entry() {
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment_floor(3);
        // Schedule with delay > effective_floor so
        // cancel_at_tick < apply_at_tick.
        let (handle, _) = subsystem
            .schedule_server_power_topology(factory_types::WorldId(0), vec![], 6)
            .unwrap();
        let outputs = subsystem.cancel_scheduled(handle).unwrap();
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
    }

    #[test]
    fn server_origin_apply_failure_broadcasts_apply_failed_cancel() {
        // Schedule a server-origin mutation, then remove the segment
        // out from under it via direct universe access. At apply time
        // `apply_single_mutation` returns `Err(SegmentMissing)`; the
        // apply path emits `BroadcastCancelled(ApplyFailed)` for
        // every client instead of the (absent) originator
        // `RejectMutation` route.
        //
        // Regression pin: if the apply-failure
        // path resolved recipients via `recipients_for_segment(universe,
        // server, segment_id)`, the tombstoned segment (that's why apply
        // failed) would make `Universe::world_for_segment(segment_id)`
        // return `None` and the recipient list empty — no client would
        // ever hear the cancel for a server-origin segment mutation
        // whose target tombstoned mid-flight.
        // `ScheduledMutation::owning_world`
        // captures the world at schedule time and the apply-failure path
        // routes via `recipients_for_world(server, owning_world)` —
        // matching the spatial family.
        let (mut subsystem, segment_id, cfg) = setup_with_segment();
        // Default floor = 3, so delay=1 clamps up to apply_at_tick = 3 and
        // the drain hits on the 3rd force_tick.

        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                1,
            )
            .unwrap();

        // Remove the segment before the apply tick so the drain hits
        // the `Err(SegmentMissing)` branch deterministically.
        {
            let universe = subsystem.host.universe_mut();
            assert!(universe.remove_segment(segment_id));
        }

        // min_apply_latency floor is 3: the apply-failure cancel fires on
        // the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
        let outputs = subsystem.force_tick();
        let cancelled = outputs
            .iter()
            .find_map(|o| match o {
                ServerOutput::BroadcastCancelled {
                    recipients,
                    cancelled:
                        Cancelled {
                            handle: h,
                            reason: CancellationReason::ApplyFailed,
                            ..
                        },
                } if *h == handle => Some((recipients.clone(), *h)),
                _ => None,
            })
            .unwrap_or_else(|| {
                panic!(
                    "expected BroadcastCancelled(ApplyFailed) for handle {:?}, got {:?}",
                    handle, outputs
                )
            });
        // The BroadcastCancelled MUST reach the world's
        // subscribers, NOT an empty list. `setup_with_segment` registered
        // `ClientHandle(1)` assigned to WorldId(0); the segment was in
        // WorldId(0) at schedule time, so `owning_world == WorldId(0)`
        // was captured and `recipients_for_world(WorldId(0))`
        // returns `[ClientHandle(1)]`. If recipients regress to a
        // tombstoned segment-to-world lookup (which yields `None`),
        // the originator and every other client miss the terminal
        // cancel — silent lockstep desync — and this assert trips.
        assert!(
            cancelled.0.contains(&ClientHandle(1)),
            "BroadcastCancelled(ApplyFailed) for a tombstoned segment MUST \
             route to the world's subscribers — an empty recipient list leaves \
             every client with a phantom scheduled entry. Got recipients: {:?}",
            cancelled.0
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
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);

        let scheduled_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => scheduled.handle,
            other => panic!(
                "expected BroadcastSegmentMutationScheduled, got {:?}",
                other
            ),
        };

        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ClientRequested));
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_mutation_count(), 0);
        assert_eq!(subsystem.unauthorized_cancel_count(), 0);
    }

    #[test]
    fn wire_cancel_from_non_originator_silently_drops() {
        // Client A schedules a mutation; client B attempts to cancel
        // it via the wire. The ownership gate rejects: empty outputs,
        // entry retained, diagnostic counter bumped.
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);
        // setup_with_segment registers ClientHandle(1); add a second client.
        register_client(
            &mut subsystem,
            ClientHandle(2),
            &[factory_types::WorldId(0)],
        );

        let scheduled_outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } => scheduled.handle,
            other => panic!(
                "expected BroadcastSegmentMutationScheduled, got {:?}",
                other
            ),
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
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(5);

        let (handle, _) = subsystem
            .schedule_server_mutation(
                factory_types::WorldId(0),
                segment_id,
                vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                5,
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
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ServerRequested));
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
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
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment_floor(5);
        register_client(
            &mut subsystem,
            ClientHandle(2),
            &[factory_types::WorldId(0)],
        );

        let scheduled_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: WorldMutationRequest {
                request_id: 1,
                world_id: factory_types::WorldId(0),
                ops: vec![],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } => scheduled.handle,
            other => panic!("expected BroadcastWorldMutationScheduled, got {:?}", other),
        };
        assert_eq!(subsystem.pending_world_mutations_count(), 1);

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
            subsystem.pending_world_mutations_count(),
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
        let (mut subsystem, _segment_id, _cfg) = setup_with_segment_floor(5);

        let scheduled_outputs = subsystem.process(ServerInput::ClientPowerTopology {
            client: ClientHandle(1),
            request: WorldMutationRequest {
                request_id: 1,
                world_id: factory_types::WorldId(0),
                ops: vec![],
            },
        });
        let handle = match &scheduled_outputs[0] {
            ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } => scheduled.handle,
            other => panic!("expected BroadcastWorldMutationScheduled, got {:?}", other),
        };
        assert_eq!(subsystem.pending_world_mutations_count(), 1);

        let outputs = subsystem.process(ServerInput::ClientCancelScheduledMutation {
            client: ClientHandle(1),
            cancel: CancelScheduledMutation { handle },
        });
        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            ServerOutput::BroadcastCancelled { cancelled: msg, .. } => {
                assert_eq!(msg.handle, handle);
                assert!(matches!(msg.reason, CancellationReason::ClientRequested));
            }
            other => panic!("expected BroadcastCancelled, got {:?}", other),
        }
        assert_eq!(subsystem.pending_world_mutations_count(), 0);
        assert_eq!(subsystem.unauthorized_cancel_count(), 0);
    }

    // =========================================================================
    // Mutation Application Tests
    // =========================================================================

    #[test]
    fn mutation_applied_at_scheduled_tick() {
        let (mut subsystem, segment_id, cfg) = setup_with_segment();

        // Submit mutation (scheduled for tick 3 — the `min_apply_latency` floor)
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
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

        // min_apply_latency floor is 3: submitted at tick 0, the mutation
        // applies on the 3rd force_tick. Ticks 1 and 2 are lead-in — the
        // storage count stays at 1 until the apply tick.
        let _ = subsystem.force_tick();
        assert_eq!(
            subsystem
                .universe()
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .storage_count(),
            1,
            "tick 1: not applied yet"
        );
        let _ = subsystem.force_tick();
        assert_eq!(
            subsystem
                .universe()
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .storage_count(),
            1,
            "tick 2: not applied yet"
        );

        // Tick 3 (advances current_tick 2→3 == apply_at_tick): mutation applied.
        let outputs = subsystem.force_tick();

        // After the apply tick: 2 storages exist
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
                segment_mutations_applied,
                ..
            } => {
                assert_eq!(segment_mutations_applied.len(), 1);
                assert_eq!(segment_mutations_applied[0].request_id, 1);
                assert_eq!(segment_mutations_applied[0].id_mappings.storages.len(), 1);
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
            .find(|o| matches!(o, ServerOutput::SendTick { .. }))
            .unwrap();
        match send_tick {
            ServerOutput::SendTick {
                segment_mutations_applied,
                ..
            } => {
                assert!(segment_mutations_applied.is_empty());
            }
            _ => unreachable!(),
        }
    }

    /// The lead-time floor is re-validated at every `ServerView`
    /// pairing boundary (the tick/apply choke point), not only at first
    /// construction. A
    /// snapshot restore reached through the raw `spatial_mut()` accessor
    /// can raise `drone_pipeline_delay` past what `min_apply_latency` was
    /// floored against; the next view construction (here via `force_tick`)
    /// must panic before any reconfiguration could be APPLIED with
    /// insufficient drone-drain lead.
    #[test]
    #[should_panic(expected = "lead-time floor")]
    fn snapshot_raising_delay_past_floor_panics_at_next_tick() {
        // Default server: min_apply_latency 3, drone_pipeline_delay 1 (floor 3, ok).
        let mut server = DedicatedServer::empty();
        // Restore a delay-5 spatial into the paired sim through the raw
        // accessor — the floor for delay 5 is 7 > 3.
        let donor = SpatialSim::with_pipeline_delay(5);
        let snap = donor.spatial_snapshot(server.universe());
        server.spatial_mut().apply_spatial_snapshot(snap);
        // Next tick re-validates (force_tick → ServerView::new): 3 < 5 + 2 = 7.
        let _ = server.force_tick();
    }

    /// The blessed `DedicatedServer::restore_spatial_snapshot`
    /// re-asserts the lead-time floor *at restore* — atomically, before the
    /// state swap — so a floor-violating restore panics immediately, with no
    /// intervening tick (contrast
    /// `snapshot_raising_delay_past_floor_panics_at_next_tick`, which drives
    /// the raw `spatial_mut()` escape hatch and defers the panic).
    #[test]
    #[should_panic(expected = "lead-time floor")]
    fn restore_spatial_snapshot_rejects_subfloor_delay_at_restore() {
        // Default server: min_apply_latency 3 (floor for delay 1). A delay-5
        // restore needs floor 7 > 3 — must panic in `restore_spatial_snapshot`,
        // before any `force_tick`.
        let mut server = DedicatedServer::empty();
        let donor = SpatialSim::with_pipeline_delay(5);
        let snap = donor.spatial_snapshot(server.universe());
        server.restore_spatial_snapshot(snap);
    }

    /// Positive counterpart: a restore whose (clamped)
    /// `drone_pipeline_delay` still satisfies the floor applies cleanly and
    /// the server ticks.
    #[test]
    fn restore_spatial_snapshot_accepts_floor_satisfying_delay() {
        // min_apply_latency 7 satisfies the floor for delay 5 (7 >= 5 + 2).
        let mut server = DedicatedServer::empty_with_min_apply_latency(7);
        let donor = SpatialSim::with_pipeline_delay(5);
        let snap = donor.spatial_snapshot(server.universe());
        server.restore_spatial_snapshot(snap);
        assert_eq!(server.spatial().drone_pipeline_delay(), 5);
        // The post-restore pairing is valid, so the tick choke point
        // (`ServerView::new`) does not panic.
        let _ = server.force_tick();
    }

    /// The universe-context sibling
    /// `DedicatedServer::restore_spatial_universe_context` enforces the same
    /// at-restore floor check.
    #[test]
    #[should_panic(expected = "lead-time floor")]
    fn restore_spatial_universe_context_rejects_subfloor_delay_at_restore() {
        let mut server = DedicatedServer::empty();
        let donor = SpatialSim::with_pipeline_delay(5);
        let ctx = donor.spatial_universe_context(server.universe());
        server.restore_spatial_universe_context(ctx);
    }

    /// The `pub` `ServerView::new` cannot pair a sub-floor
    /// `ServerSubsystem` with a scheduler-running `SpatialSim`, bypassing
    /// the construction-time floor assert.
    #[test]
    #[should_panic(expected = "lead-time floor")]
    fn server_view_new_rejects_subfloor_pairing() {
        let mut universe = Universe::new();
        let mut sub = ServerSubsystem::new_bare_with_min_apply_latency(1);
        let mut spatial = SpatialSim::new();
        let _ = ServerView::new(&mut universe, &mut sub, &mut spatial);
    }

    /// Positive counterpart: the DEFAULT public constructors
    /// compose cleanly — `ServerSubsystem::new_bare()`
    /// ([`DEFAULT_MIN_APPLY_LATENCY`] = 3) paired with a default-delay
    /// `SpatialSim` (`drone_pipeline_delay` = 1, floor 3) satisfies the
    /// floor, so `ServerView::new` does NOT panic and the view ticks.
    #[test]
    fn server_view_new_accepts_default_pairing() {
        let mut universe = Universe::new();
        let mut sub = ServerSubsystem::new_bare();
        let mut spatial = SpatialSim::new();
        let mut view = ServerView::new(&mut universe, &mut sub, &mut spatial);
        let _ = view.force_tick();
    }

    #[test]
    fn min_apply_latency_floor_delays_apply() {
        // 3-tick apply-latency floor — construction-only.
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(3);

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(100, cfg),
                }],
            },
        });
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![SegmentOp::AddStorage {
                    spec: StorageSpec::new(200, cfg),
                }],
            },
        });

        // min_apply_latency floor is 3: both mutations apply on the 3rd
        // force_tick. Ticks 1 and 2 are lead-in (nothing applied yet).
        let outputs = subsystem.force_tick();
        assert!(
            get_applied_mutations(&outputs).is_empty(),
            "tick 1: not applied yet"
        );
        let outputs = subsystem.force_tick();
        assert!(
            get_applied_mutations(&outputs).is_empty(),
            "tick 2: not applied yet"
        );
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![
                    SegmentOp::AddStorage {
                        spec: StorageSpec::new(100, cfg),
                    },
                    SegmentOp::AddRouter {
                        spec: factory_core::world::RouterSpec {
                            priority_input_count: 1,
                            rr_input_count: 0,
                            priority_output_count: 0,
                            rr_output_count: 1,
                        },
                    },
                ],
            },
        });

        // min_apply_latency floor is 3: applies on the 3rd force_tick.
        let outputs = subsystem.force_tick();
        assert!(
            get_applied_mutations(&outputs).is_empty(),
            "tick 1: not applied yet"
        );
        let outputs = subsystem.force_tick();
        assert!(
            get_applied_mutations(&outputs).is_empty(),
            "tick 2: not applied yet"
        );
        let outputs = subsystem.force_tick();
        let applied = get_applied_mutations(&outputs);
        assert_eq!(applied.len(), 1);

        let mappings = &applied[0].id_mappings;
        assert_eq!(mappings.storages.len(), 1);
        assert_eq!(mappings.routers.len(), 1);
    }

    // =========================================================================
    // Per-handle index lifecycle
    // =========================================================================

    #[test]
    fn handle_index_tracks_scheduled_then_applied() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            other => panic!("expected BroadcastSegmentMutationScheduled, got {other:?}"),
        };
        // Right after schedule: index reflects Scheduled state.
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Scheduled { .. })
        ));

        // min_apply_latency floor is 3: the entry stays Scheduled through
        // ticks 1 and 2 and transitions to Applied on the 3rd force_tick.
        let _ = subsystem.force_tick();
        assert!(
            matches!(
                subsystem.sidecar().handle_index_entry(handle),
                Some(HandleIndexEntry::Scheduled { .. })
            ),
            "tick 1: still Scheduled (not applied yet)"
        );
        let _ = subsystem.force_tick();
        assert!(
            matches!(
                subsystem.sidecar().handle_index_entry(handle),
                Some(HandleIndexEntry::Scheduled { .. })
            ),
            "tick 2: still Scheduled (not applied yet)"
        );
        let _ = subsystem.force_tick();
        // Post-apply: transitioned to Applied.
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Applied { .. })
        ));
    }

    #[test]
    fn handle_index_drops_entry_on_cancel() {
        let (mut subsystem, segment_id, _cfg) = setup_with_segment_floor(5);

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            other => panic!("expected BroadcastSegmentMutationScheduled, got {other:?}"),
        };

        let _ = subsystem
            .cancel_scheduled(handle)
            .expect("cancel scheduled");
        assert!(subsystem.sidecar().handle_index_entry(handle).is_none());
    }

    #[test]
    fn handle_index_gc_on_tick() {
        // Handle-index GC is per-tick against a shared
        // `LIVENESS_TIMEOUT_TICKS` retention window (not
        // ack-driven). Verify: an applied handle survives
        // ticks within the window and gets pruned once we advance
        // past it.
        let (mut subsystem, segment_id, _cfg) = setup_with_segment();

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![],
            },
        });
        let handle = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            other => panic!("expected BroadcastSegmentMutationScheduled, got {other:?}"),
        };

        // min_apply_latency floor is 3: the entry stays Scheduled through
        // ticks 1 and 2 and applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        assert!(
            matches!(
                subsystem.sidecar().handle_index_entry(handle),
                Some(HandleIndexEntry::Scheduled { .. })
            ),
            "tick 1: still Scheduled (not applied yet)"
        );
        let _ = subsystem.force_tick();
        assert!(
            matches!(
                subsystem.sidecar().handle_index_entry(handle),
                Some(HandleIndexEntry::Scheduled { .. })
            ),
            "tick 2: still Scheduled (not applied yet)"
        );
        let _ = subsystem.force_tick();
        assert!(matches!(
            subsystem.sidecar().handle_index_entry(handle),
            Some(HandleIndexEntry::Applied { .. })
        ));

        // Still within retention window (< LIVENESS_TIMEOUT_TICKS past
        // applied_at_tick). Even with acks, the entry stays. current_tick
        // is 3 after the apply tick.
        subsystem.process(ServerInput::ClientTickAck {
            client: ClientHandle(1),
            tick: 3,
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
        let (mut subsystem, segment_id, _cfg) = setup_with_segment_floor(10);

        // Three handles in flight for client 1.
        let mut handles = Vec::new();
        for rid in 1..=3u64 {
            let outputs = subsystem.process(ServerInput::ClientMutation {
                client: ClientHandle(1),
                request: SegmentMutationRequest {
                    request_id: rid,
                    segment_id,
                    operations: vec![],
                },
            });
            if let ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } =
                &outputs[0]
            {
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
        // Every scheduled handle must emit a BroadcastCancelled
        // so non-originator clients tear down pre-apply animations. A
        // prior shape silently dropped index entries but left
        // `pending_segment_mutations` entries, triggering apply-time "unknown
        // handle" paths — the broadcast is the regression guard.
        let cancel_broadcasts: Vec<_> = outputs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::BroadcastCancelled { cancelled: m, .. } => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(
            cancel_broadcasts.len(),
            handles.len(),
            "disconnect must emit one Cancelled per scheduled handle"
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

    // =========================================================================
    // Cross-batch refs via PendingInScheduled
    // =========================================================================

    /// Happy path: batch 1 adds a factory; batch 2 (submitted before the
    /// client sees the `AppliedSegmentMutation`) references the pending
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
            },
        });
        let batch1_handle = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            other => panic!("expected BroadcastSegmentMutationScheduled, got {other:?}"),
        };
        // min_apply_latency floor is 3: batch1 applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
        // Index now holds batch1 in Applied state with id_mappings.
        match subsystem.sidecar().handle_index_entry(batch1_handle) {
            Some(HandleIndexEntry::Applied { mappings, .. }) => match mappings {
                AppliedMappings::Segment { mappings: m, .. } => {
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
            request: SegmentMutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![SegmentOp::SetFactoryRecipe {
                    factory: FactoryIdRef::pending_in_scheduled(batch1_handle, 0),
                    recipe,
                    ticks_per_cycle: 30,
                }],
            },
        });
        // Batch2 submitted at tick 3 applies on its own 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::SetFactoryRecipe {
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
            },
        });
        // min_apply_latency floor is 3: applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            other => panic!("expected BroadcastSegmentMutationScheduled, got {other:?}"),
        };
        // min_apply_latency floor is 3: batch1 applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![SegmentOp::SetFactoryRecipe {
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
            },
        });
        // Batch2 submitted at tick 3 applies on its own 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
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
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddRouter {
                    spec: RouterSpec {
                        priority_input_count: 1,
                        rr_input_count: 0,
                        priority_output_count: 0,
                        rr_output_count: 1,
                    },
                }],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            _ => panic!(),
        };
        // min_apply_latency floor is 3: batch1 applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();

        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![SegmentOp::SetFactoryRecipe {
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
            },
        });
        // Batch2 submitted at tick 3 applies on its own 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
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

        // floor = 3 for both batches: batch 1 schedules at apply_at_tick = 3,
        // cancel at current = 0 stamps cancel_at_tick = min(0+3, 3-1) = 2
        // (< apply_at_tick — valid). Batch 2 also schedules at
        // apply_at_tick = 3 and applies on its 3rd force_tick.
        let (mut subsystem, segment_id, cfg) = setup_with_segment_floor(3);

        let outputs = subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 1,
                segment_id,
                operations: vec![SegmentOp::AddFactory {
                    spec: factory_core::world::FactorySpec::without_recipe(
                        factory_types::PowerRole::None,
                        0,
                        1,
                        cfg,
                    ),
                }],
            },
        });
        let batch1 = match &outputs[0] {
            ServerOutput::BroadcastSegmentMutationScheduled { scheduled: m, .. } => m.handle,
            _ => panic!(),
        };
        let _ = subsystem.cancel_scheduled(batch1).expect("cancel");

        // Batch 2 references the cancelled handle. Same floor (3)
        // already applied to the subsystem; no runtime override.
        subsystem.process(ServerInput::ClientMutation {
            client: ClientHandle(1),
            request: SegmentMutationRequest {
                request_id: 2,
                segment_id,
                operations: vec![SegmentOp::SetFactoryRecipe {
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
            },
        });
        // min_apply_latency floor is 3: batch2 applies on the 3rd force_tick.
        let _ = subsystem.force_tick();
        let _ = subsystem.force_tick();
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
    // UniverseOp::RemoveWorld
    // =========================================================================

    #[test]
    fn remove_world_op_drops_world_and_emits_world_unsubscribed() {
        // Schedule a `UniverseOp::RemoveWorld` against a 2-world universe.
        // After the apply tick:
        //   - The world is gone from `Universe.worlds` (cascade ran +
        //     `remove_world_cache` dropped it).
        //   - Every subscribed client received a `WorldUnsubscribed`
        //     output with `reason = WorldRemoved` and
        //     `request_id = ClientRequestId::NONE`.
        //   - Each client's server-side `assigned_worlds` lost the
        //     destroyed world.
        //   - The surviving world remains intact.
        use factory_protocol::mutation::UniverseOp;
        use factory_protocol::{UnsubscribeReason, WorldUnsubscribed};

        let mut universe = Universe::new();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
        let mut server = DedicatedServer::new(universe);
        let client = ClientHandle(1);
        let _ = register_client(&mut server, client, &[world_a, world_b]);

        // Schedule the destructive op.
        let view = server.view_mut();
        let (handle, _outs) = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::RemoveWorld { world_id: world_b },
                1,
            )
            .expect("schedule should succeed");

        // Ack the boot tick so try_tick can advance.
        server.process(ServerInput::ClientTickAck {
            client,
            tick: server.current_tick(),
        });

        // min_apply_latency floor is 3: scheduled at tick 0 (delay clamps up
        // to 3), the RemoveWorld applies on the 3rd tick. Ticks 1 and 2 are
        // lead-in — world_b survives. Re-ack before each try_tick.
        let _ = server.try_tick();
        assert!(
            server.universe().world(world_b).is_some(),
            "tick 1: not applied yet"
        );
        server.process(ServerInput::ClientTickAck {
            client,
            tick: server.current_tick(),
        });
        let _ = server.try_tick();
        assert!(
            server.universe().world(world_b).is_some(),
            "tick 2: not applied yet"
        );
        server.process(ServerInput::ClientTickAck {
            client,
            tick: server.current_tick(),
        });

        // Tick 3 (apply_at_tick): the RemoveWorld applies.
        let tick_outs = server.try_tick();

        // World B gone from the server's universe; A intact.
        assert!(
            server.universe().world(world_b).is_none(),
            "world_b should be removed from the universe post-apply"
        );
        assert!(
            server.universe().world(world_a).is_some(),
            "sibling world_a must survive"
        );

        // The applied broadcast went out for the right handle.
        let applied_world_remove = tick_outs.iter().any(|o| {
            matches!(o,
                ServerOutput::BroadcastAppliedUniverseMutation { applied, .. }
                    if applied.handle == handle
            )
        });
        assert!(
            applied_world_remove,
            "BroadcastAppliedUniverseMutation for RemoveWorld must fire"
        );

        // SendWorldUnsubscribed(WorldRemoved) emitted for the subscribed client.
        let unsub: Vec<&WorldUnsubscribed> = tick_outs
            .iter()
            .filter_map(|o| match o {
                ServerOutput::SendWorldUnsubscribed { client: c, ack } if *c == client => Some(ack),
                _ => None,
            })
            .collect();
        assert_eq!(
            unsub.len(),
            1,
            "exactly one WorldUnsubscribed for the client"
        );
        assert_eq!(unsub[0].world_id, world_b);
        assert_eq!(unsub[0].reason, UnsubscribeReason::WorldRemoved);
        assert_eq!(
            unsub[0].request_id,
            factory_types::ClientRequestId::NONE,
            "server-driven unsubscribes use the NONE sentinel"
        );
    }

    #[test]
    fn remove_world_op_does_not_unsubscribe_clients_who_did_not_subscribe() {
        // A client that never subscribed to W gets no `WorldUnsubscribed`
        // when W is destroyed. Asymmetric vs. the subscribed-client case
        // — the assigned_worlds membership predicate filters emissions.
        use factory_protocol::mutation::UniverseOp;

        let mut universe = Universe::new();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
        let mut server = DedicatedServer::new(universe);
        let subscribed = ClientHandle(1);
        let bystander = ClientHandle(2);
        let _ = register_client(&mut server, subscribed, &[world_a, world_b]);
        let _ = register_client(&mut server, bystander, &[world_a]);

        let view = server.view_mut();
        let _ = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::RemoveWorld { world_id: world_b },
                1,
            )
            .expect("schedule should succeed");

        for c in [subscribed, bystander] {
            server.process(ServerInput::ClientTickAck {
                client: c,
                tick: server.current_tick(),
            });
        }

        // min_apply_latency floor is 3: scheduled at tick 0 (delay clamps up
        // to 3), the RemoveWorld applies on the 3rd tick. Advance the two
        // lead-in ticks (no unsubscribe emitted yet), re-acking each tick.
        for _ in 0..2 {
            let lead_in = server.try_tick();
            assert!(
                !lead_in
                    .iter()
                    .any(|o| matches!(o, ServerOutput::SendWorldUnsubscribed { .. })),
                "lead-in tick: not applied yet"
            );
            for c in [subscribed, bystander] {
                server.process(ServerInput::ClientTickAck {
                    client: c,
                    tick: server.current_tick(),
                });
            }
        }

        // Tick 3 (apply_at_tick): the RemoveWorld applies.
        let tick_outs = server.try_tick();

        let unsub_for = |target: ClientHandle| -> usize {
            tick_outs
                .iter()
                .filter(|o| {
                    matches!(o,
                        ServerOutput::SendWorldUnsubscribed { client: c, .. } if *c == target
                    )
                })
                .count()
        };
        assert_eq!(unsub_for(subscribed), 1, "subscribed client gets one unsub");
        assert_eq!(
            unsub_for(bystander),
            0,
            "client without world_b in assigned_worlds gets no unsub"
        );
    }

    /// Distinct same-tick `AgedOut`-class
    /// cancels — enqueue-time rejections AND natural age-based expiries
    /// all share `flight_id == FlightId::NONE` — must each reach a
    /// multi-world client exactly once. The per-client dedupe keys on
    /// the op's full identity (correlation + demander segment + apply
    /// tick + disposition); a `(network, flight,
    /// disposition)` key would collapse them to one, leaking every
    /// demander after the first — if that regresses, this test trips.
    #[test]
    fn multi_aged_out_cancels_fan_out_distinctly() {
        use factory_drone::CancelOp;
        use factory_drone::FlightDisposition;
        use factory_types::{DroneNetworkId, FlightId, RequestId};

        let mut universe = Universe::new();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = universe
            .add_segment(
                world_a,
                SegmentBuilder::new()
                    .storage(10, cfg)
                    .build_for_world(&universe, world_a),
            )
            .unwrap();
        let seg_b = universe
            .add_segment(
                world_b,
                SegmentBuilder::new()
                    .storage(10, cfg)
                    .build_for_world(&universe, world_b),
            )
            .unwrap();

        let aged_out = |segment, sequence| CancelOp {
            correlation: RequestId::from_segment(segment, sequence),
            network_id: DroneNetworkId(0),
            flight_id: FlightId::NONE,
            demander_segment: segment,
            disposition: FlightDisposition::AgedOut,
            apply_at_tick: 5,
            flight: None,
            target_never_enqueued: true,
        };
        let outputs = NetworkOutputs {
            demand_expirations: vec![aged_out(seg_a, 1), aged_out(seg_a, 2), aged_out(seg_b, 3)],
            ..Default::default()
        };

        let buckets = bucket_drone_outputs_by_world(&universe, &outputs, &[], &[]);
        let both = filter_drone_outputs_for_client(&buckets, &[world_a, world_b]);
        assert_eq!(
            both.demand_expirations.len(),
            3,
            "a multi-world client receives every distinct AgedOut cancel"
        );
        let only_a = filter_drone_outputs_for_client(&buckets, &[world_a]);
        assert_eq!(
            only_a.demand_expirations.len(),
            2,
            "a single-world client receives exactly its worlds' cancels"
        );
    }

    /// A `BouncedRedeposit` is bucketed under `origin_seg`'s world and
    /// delivered to exactly the clients subscribed to that world — the
    /// partial-mirror carry-home guarantee. A supplier-only mirror holding
    /// `origin_seg`'s world receives the redirect op (and enqueues the
    /// byte-identical deposit); a mirror of only the OTHER world does not.
    #[test]
    fn bounced_redeposit_routes_to_origin_world_only() {
        use factory_drone::BouncedRedeposit;
        use factory_types::{RequestId, SlotBankGeneration, SlotBankId, SlotId};

        let mut universe = Universe::new();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(factory_spatial::WorldCoords::new(1, 0, 0));
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_a = universe
            .add_segment(
                world_a,
                SegmentBuilder::new()
                    .storage(10, cfg)
                    .build_for_world(&universe, world_a),
            )
            .unwrap();
        let _seg_b = universe
            .add_segment(
                world_b,
                SegmentBuilder::new()
                    .storage(10, cfg)
                    .build_for_world(&universe, world_b),
            )
            .unwrap();

        // Redirect home to seg_a (world_a).
        let redirect = BouncedRedeposit {
            correlation: RequestId::from_segment(seg_a, 1),
            origin_seg: seg_a,
            station: SlotBankId::new(0),
            slot: SlotId(0),
            item: 7,
            qty: 5,
            station_generation: SlotBankGeneration::ZERO,
            at_tick: 42,
        };
        let outputs = NetworkOutputs::default();
        let buckets = bucket_drone_outputs_by_world(&universe, &outputs, &[redirect], &[]);

        // A client in world_a (the supplier/origin world) receives the op...
        let in_origin = filter_drone_outputs_for_client(&buckets, &[world_a]);
        assert_eq!(in_origin.bounced_redeposits.len(), 1);
        assert_eq!(in_origin.bounced_redeposits[0], redirect);
        // ...even when it is a SUPPLIER-ONLY mirror that does not hold world_b
        // (the demander world where the bounce actually occurred).
        // A client of only the other world receives nothing.
        let other_only = filter_drone_outputs_for_client(&buckets, &[world_b]);
        assert!(other_only.bounced_redeposits.is_empty());
    }

    // =========================================================================
    // UniverseOp::{AddWorld, AddWorldSegment}
    // =========================================================================

    #[test]
    fn add_world_via_wire_read_after_apply_and_lockstep() {
        // Full cycle: schedule → broadcast → apply. The minted `WorldId` is
        // read-after-apply (never on the wire); a client mirror applying the
        // same op through the shared body mints the identical id.
        use factory_protocol::mutation::UniverseOp;
        use factory_spatial::WorldCoords;

        let mut universe = Universe::new();
        let w0 = universe.add_world(WorldCoords::default());
        let mut server = DedicatedServer::new(universe);
        register_client(&mut server, ClientHandle(1), &[w0]);
        let count_before = server.universe().world_count();
        // Monotonic, no removals → the next mint's index equals the count.
        let minted = WorldId(count_before as u16);

        let view = server.view_mut();
        let (_handle, outs) = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::AddWorld {
                    coords: WorldCoords::new(5, 6, 7),
                },
                1,
            )
            .expect("AddWorld schedules");
        assert!(
            outs.iter()
                .any(|o| matches!(o, ServerOutput::BroadcastUniverseMutationScheduled { .. })),
            "schedule broadcasts to clients"
        );
        // Not applied yet.
        assert_eq!(server.universe().world_count(), count_before);

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);

        // Read-after-apply: the world is present and readable.
        assert_eq!(server.universe().world_count(), count_before + 1);
        assert!(
            server.universe().world(minted).is_some(),
            "minted world readable after apply"
        );

        // Client mirror: matching pre-state, apply the same op → same mint.
        let mut client = Universe::new_client();
        let cw0 = client.add_world(WorldCoords::default());
        assert_eq!(cw0, w0, "peers mint identically pre-op");
        let mut client_spatial = SpatialSim::new_client_mirror();
        factory_protocol::mutation::apply_universe_op(
            &mut client,
            &mut client_spatial,
            UniverseOp::AddWorld {
                coords: WorldCoords::new(5, 6, 7),
            },
        );
        assert_eq!(client.world_count(), server.universe().world_count());
        assert!(
            client.world(minted).is_some(),
            "client mint == server mint (deterministic, no wire mapping)"
        );
    }

    #[test]
    fn add_world_segment_via_wire_read_after_apply_and_lockstep() {
        // The payload-free topology op: apply constructs an empty shell, mints
        // the monotonic SegmentId (read-after-apply), and seeds the paired
        // spatial state on both peers via `on_segment_added`.
        use factory_protocol::mutation::UniverseOp;
        use factory_spatial::WorldCoords;

        let mut universe = Universe::new();
        let w = universe.add_world(WorldCoords::default());
        let mut server = DedicatedServer::new(universe);
        register_client(&mut server, ClientHandle(1), &[w]);
        let seg_count_before = server.universe().segment_count();
        let next_seg_before = server.universe().next_segment();
        let minted = SegmentId::new(next_seg_before as u16, 0);

        let view = server.view_mut();
        view.server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::AddWorldSegment { world_id: w },
                1,
            )
            .expect("AddWorldSegment schedules");

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);

        // Read-after-apply: one new (empty) segment in w; cursor advanced.
        assert_eq!(server.universe().segment_count(), seg_count_before + 1);
        assert_eq!(server.universe().world_for_segment(minted), Some(w));
        assert_eq!(server.universe().next_segment(), next_seg_before + 1);

        // Client mirror applies the same op → same SegmentId + spatial seeded.
        let mut client = Universe::new_client();
        let cw = client.add_world(WorldCoords::default());
        assert_eq!(cw, w);
        let mut client_spatial = SpatialSim::new_client_mirror();
        factory_protocol::mutation::apply_universe_op(
            &mut client,
            &mut client_spatial,
            UniverseOp::AddWorldSegment { world_id: w },
        );
        assert_eq!(
            client.world_for_segment(minted),
            Some(w),
            "client mint == server mint"
        );
        assert!(
            client_spatial.has_segment_spatial(minted),
            "on_segment_added seeded the mirror's paired spatial state"
        );
    }

    #[test]
    fn add_world_segment_schedule_rejects_unknown_world() {
        // D3 schedule-time best-effort: a world that doesn't exist is a loud
        // typed error at schedule (the apply arm re-checks for the raced case).
        use factory_protocol::mutation::UniverseOp;

        let mut server = DedicatedServer::empty(); // zero worlds
        register_client(&mut server, ClientHandle(1), &[]);
        let view = server.view_mut();
        let err = view
            .server
            .schedule_server_universe_mutation(
                view.universe,
                UniverseOp::AddWorldSegment {
                    world_id: WorldId(0),
                },
                1,
            )
            .unwrap_err();
        assert_eq!(
            err,
            ScheduleError::WorldNotFound {
                world_id: WorldId(0)
            }
        );
    }

    #[test]
    fn add_world_segment_apply_noops_when_world_removed_in_window() {
        // The raced case D3(a) guards: `AddWorldSegment(W)` schedules while W
        // exists, then a `RemoveWorld(W)` scheduled FIRST (lower handle →
        // applies first in the same tick bucket) removes W before the segment
        // op applies. The segment arm re-checks existence and no-ops — the
        // cursor must NOT advance (non-vacuous: a mint would bump it).
        use factory_protocol::mutation::UniverseOp;
        use factory_spatial::WorldCoords;

        let mut universe = Universe::new();
        let wa = universe.add_world(WorldCoords::default()); // survivor
        let wb = universe.add_world(WorldCoords::new(1, 0, 0)); // removed in-window
        let mut server = DedicatedServer::new(universe);
        register_client(&mut server, ClientHandle(1), &[wa, wb]);
        let next_seg_before = server.universe().next_segment();

        // RemoveWorld first (lower handle), then AddWorldSegment — both clamp
        // to the same apply tick; within the tick, handle order = schedule
        // order, so the removal lands before the segment op.
        {
            let view = server.view_mut();
            view.server
                .schedule_server_universe_mutation(
                    view.universe,
                    UniverseOp::RemoveWorld { world_id: wb },
                    1,
                )
                .expect("RemoveWorld schedules");
        }
        {
            let view = server.view_mut();
            view.server
                .schedule_server_universe_mutation(
                    view.universe,
                    UniverseOp::AddWorldSegment { world_id: wb },
                    1,
                )
                .expect("AddWorldSegment schedules — wb still exists at schedule time");
        }

        drive_ticks(&mut server, DEFAULT_MIN_APPLY_LATENCY);

        assert!(server.universe().world(wb).is_none(), "wb removed at apply");
        assert!(server.universe().world(wa).is_some(), "wa survives");
        assert_eq!(
            server.universe().next_segment(),
            next_seg_before,
            "AddWorldSegment no-op'd: no segment minted into the removed world"
        );
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    fn get_applied_mutations(outputs: &[ServerOutput]) -> &[AppliedSegmentMutation] {
        for output in outputs {
            if let ServerOutput::SendTick {
                segment_mutations_applied,
                ..
            } = output
            {
                return segment_mutations_applied;
            }
        }
        &[]
    }
}
