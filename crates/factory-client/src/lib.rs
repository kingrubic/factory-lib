//! Synchronous state machine for factory client simulation.
//!
//! This crate provides [`NetworkedClient`], a pure synchronous container for
//! running factory client simulation. It is transport-agnostic - networking
//! is handled by the embedding application. The container owns three disjoint
//! top-level fields: a [`SimHost`](factory_core::SimHost) (the `Universe`),
//! a [`SimState`] (sim-only state), and a [`ClientServices`] (render caches).
//!
//! The tick path is split into three phases with disjoint borrow shapes:
//! - [`NetworkedClient::tick_sim`] — Phase 1, advances `&mut Universe + &mut SimState`.
//! - [`NetworkedClient::sync_render_caches`] — Phase 2, syncs `&Universe + &mut SimState + &mut ClientServices`.
//! - [`NetworkedClient::render_view`] — Phase 3, returns a `&self` view.
//!
//! # Two Modes of Operation
//!
//! ## Networked Mode
//!
//! For multiplayer games connected to a server:
//!
//! ```ignore
//! let mut client = NetworkedClient::new();
//!
//! // Network layer provides welcome message
//! let outputs = client.process(ClientInput::ReceiveWelcome {
//!     assigned_segments: vec![SegmentId::new(0, 0)],
//!     initial_tick: 0,
//! });
//!
//! // Load segments as requested
//! for output in outputs {
//!     if let ClientOutput::NeedSegment { segment_id } = output {
//!         let segment = load_segment(segment_id);
//!         client.process(ClientInput::LoadSegment { segment_id, segment });
//!     }
//! }
//!
//! // Per-tick loop
//! for output in client.process(ClientInput::ReceiveTick { tick, incoming_flights }) {
//!     match output {
//!         ClientOutput::SendTickAck { tick } => send_to_server(tick),
//!         ClientOutput::TickCompleted { tick } => { /* tick completed */ }
//!         _ => {}
//!     }
//! }
//! ```
//!
//! ## Listen-Host (Single-Player) Mode
//!
//! For single-player games with no network, use `factory_host::ListenHost`
//! (in the `factory-host` crate) instead of `NetworkedClient`. `ListenHost`
//! runs the authoritative server tick path and a local client sidecar
//! against one shared `Universe` in a single process.
//!
//! ```ignore
//! use factory_host::ListenHost;
//! let mut client = ListenHost::new();
//!
//! // Add segments and power networks directly
//! let world = factory_types::WorldId(0);
//! client.insert_segment(world, segment_id, segment);
//! client.add_power_network(network_id, network);
//!
//! // Game loop
//! loop {
//!     let outputs = client.tick();
//!     for output in outputs {
//!         if let ClientOutput::TickCompleted { tick } = output {
//!             // Update game state
//!         }
//!     }
//!
//!     // Render with interpolation — render_view() is `&self`-clean.
//!     let render = RenderTick::new(client.current_tick(), frame_fraction);
//!     let mut scratch: Vec<u32> = Vec::new();
//!     let view = client.render_view();
//!     if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
//!         let _distances = entry.distances_into(render, &mut scratch);
//!         // ... render belts
//!     }
//! }
//! ```
//!
//! # Render Caches
//!
//! For rendering, use the cache-based observation APIs with sub-tick interpolation:
//!
//! - **Factories**: `set_observed_factories()` + sync-on-execute + `render_view().factory_cache(seg)?.get(id).progress(render)`
//! - **Belts**: `render_view().belt_cache(seg)?.get(belt_id).distances_into(render, &mut scratch)`
//!
//! Use [`RenderTick`] for sub-tick interpolation (combines integer tick + fractional component).
//! Caches sync on wake events; reads interpolate on query without mutating the cache.

mod active_power_buffer_cache;
mod belt_cache;
mod buffer_cache;
pub mod concurrent;
mod entity_cache;
mod factory_buffer_state_cache;
mod factory_cache;
mod fluid_buffer_cache;
mod fluid_network_cache;
mod mutation_pump;
pub mod overlay;
pub mod pending_constructions;
mod render_tick;
mod render_view;
mod router_cache;
mod services;
mod station_cache;
mod storage_cache;
pub mod world;
mod world_mutations;

pub use active_power_buffer_cache::ActivePowerBufferCacheEntry;
pub use belt_cache::{BeltCacheEntry, DisplayAt, LocalBeltCache};
pub use entity_cache::{EntityCache, SyncFromSegment, SyncFromWorldRef};
pub use factory_buffer_state_cache::FactoryBufferStateCacheEntry;
pub use factory_cache::FactoryCacheEntry;
pub use fluid_buffer_cache::FluidBufferCacheEntry;
pub use fluid_network_cache::{FluidNetworkPoolCache, FluidNetworkPoolCacheEntry};
pub use render_tick::RenderTick;
pub use render_view::RenderView;
pub use router_cache::RouterCacheEntry;
pub use services::ClientServices;
pub use station_cache::StationCacheEntry;
pub use storage_cache::StorageCacheEntry;
pub use world::{ClientWorldMut, ClientWorldRef, ObservationMut, ObservationRef, ObservationSet};
use world_mutations::ClientRequestBookkeeping;
pub use world_mutations::{CancelError, SubmissionAck, WorldMutationError, WorldMutator};

// Full crate re-exports — game clients should depend only on factory-client
pub use factory_core;
pub use factory_types;

// Re-export commonly used types for convenience
pub use factory_core::drone::{DroneError, StationInfo, StationSlotInfo};
pub use factory_core::fluid::{
    FluidConnectionMutationResult, FluidConnectionResult, FluidDisconnectionMutationResult,
    FluidDisconnectionResult, FluidFlushResult, FluidNetworkError, FluidNetworkStats,
    FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
pub use factory_core::logistics::{
    MultiStack, ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, Stack,
    StackSizeConfig,
};
pub use factory_core::power::{
    ActivePowerBufferError, ActivePowerBufferInfo, EnergyBufferError, EnergyBufferInfo,
    NetworkStats, PassiveConsumerError, PassiveConsumerInfo, PassiveGeneratorError,
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNodeError,
};
pub use factory_core::production::{
    BufferSlotInfo, FactoryBufferInfo, FactoryBufferPort, FactoryStatus,
};
pub use factory_core::utils::DenseMap;
pub use factory_core::world::mutation::{
    CommitFailures, CommitResult, MutationError, RecipeChangeInfo, SegmentMutation,
    SegmentMutationBatch,
};
pub use factory_core::world::{AddSegmentError, InsertError, SegmentEntityError};
pub use factory_types::{ResearchContribution, ResearchTypeId};

use std::sync::Arc;

use factory_core::drone::messages::{
    CargoDelivery, CargoPickup, DemandExpired, DispatchNotification, DroneReturn,
};
use factory_core::world::segment::Segment;
use factory_core::world::{Universe, UniverseSnapshot};
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentMutationErrorKind, SegmentMutationRejected,
    SegmentMutationRequest, SegmentMutationScheduled,
};
use factory_protocol::power_topology::{
    AppliedWorldMutation, WorldMutationErrorKind, WorldMutationRejected, WorldMutationRequest,
    WorldMutationScheduled,
};
use factory_protocol::{
    AppliedMappings, CancelScheduledMutation, CancellationReason, Cancelled, DroneSegmentOutputs,
    ScheduledMutationHandle, SubscribeRejected, SubscribeRejectionReason, SubscribeWorld,
    UnsubscribeWorld, WorldSubscribed, WorldUnsubscribed,
};
use factory_types::{
    ActivePowerBufferId, ClientRequestId, DroneNetworkId, FactoryRef, SegmentId, SlotLimitConfigId,
    Ticks, TransportCostConfigId, WorldId,
};
use tracing::{info, warn};

/// Current state of the client subsystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientState {
    /// Waiting for welcome message from server (networked mode).
    AwaitingWelcome,
    /// Loading segments after receiving welcome.
    LoadingSegments {
        /// Number of segments loaded so far.
        loaded: usize,
        /// Total number of segments to load.
        total: usize,
    },
    /// Running simulation (ready to process ticks).
    Running,
    /// Disconnected from server.
    Disconnected,
}

/// Input events processed by the client subsystem.
///
/// Note: Does not implement `Clone` or `Debug` because `Segment` doesn't.
pub enum ClientInput {
    /// Received welcome message from server with assigned segments.
    ReceiveWelcome {
        assigned_segments: Vec<SegmentId>,
        assigned_worlds: Vec<WorldId>,
        initial_tick: Ticks,
    },
    /// Load a segment (called after welcome, game provides snapshot data).
    LoadSegment {
        segment_id: SegmentId,
        segment: Box<Segment>,
    },
    /// Received tick data from server.
    ReceiveTick {
        tick: Ticks,
        /// Per-tick segment-targeted drone outputs (cargo, returns,
        /// dispatches, pickups, demand_expirations) filtered server-side
        /// to this client's owned segments. The client applies them via
        /// `apply_drone_outputs` before each tick — see
        /// `docs/claude/drone-subsystem.md` §5a for the apply-ordering
        /// contract.
        drone_outputs: DroneSegmentOutputs,
        /// Mutations that were applied at this tick (from `ServerTick::segment_mutations_applied`).
        /// Client uses these for ID mapping confirmations. `Arc<[_]>` so
        /// the server-side fan-out can share per-world buckets across
        /// every subscriber without re-cloning the inner payloads.
        segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
        /// Power-topology requests applied at this tick
        /// (from `ServerTick::world_mutations_applied`). Client uses these for
        /// pending-ID mapping confirmations and cache sync.
        world_mutations_applied: Arc<[AppliedWorldMutation]>,
        /// Authoritative checksums for this tick if the server emitted any
        /// (non-empty only on `CHECKSUM_INTERVAL_TICKS` cadence ticks).
        /// Client compares against its own post-tick `state_hash` and emits
        /// `ClientOutput::RequestResync` on mismatch. `Arc<[_]>` so the
        /// server can fan the same allocation out to all clients.
        world_checksums: Arc<[(WorldId, u64)]>,
    },
    /// Received a mutation scheduled broadcast from server.
    ReceiveSegmentMutationScheduled(SegmentMutationScheduled),
    /// Received a mutation rejection from server (for our request).
    ReceiveSegmentMutationRejected(SegmentMutationRejected),
    /// Received a power-topology scheduled broadcast from server.
    ReceiveWorldMutationScheduled(WorldMutationScheduled),
    /// Received a power-topology rejection from server (for our request).
    ReceiveWorldMutationRejected(WorldMutationRejected),
    /// Received a cancel-broadcast from the server. Client drops the
    /// matching handle from its scheduled-mutation queue (either family)
    /// and, if it was the originator, clears the entry from its pending
    /// request map. Surfaces to the game layer as
    /// [`ClientOutput::Cancelled`] for animation teardown.
    ReceiveCancelled(Cancelled),
    /// Received a full universe snapshot from server (initial sync or resync).
    ReceiveUniverseSnapshot {
        snapshot: Box<UniverseSnapshot>,
        /// Mutations scheduled but not yet applied. Client queues these
        /// for future application at their `apply_at_tick`.
        pending_segment_mutations: Vec<SegmentMutationScheduled>,
        /// Power-topology requests scheduled but not yet applied,
        /// filtered to this client's assigned worlds. Sibling of
        /// `pending_segment_mutations` for the power-topology wire family.
        pending_world_mutations: Vec<WorldMutationScheduled>,
        /// Terminal `SegmentIdMappings` for pre-snapshot handles referenced by
        /// `pending_segment_mutations`' cross-batch refs. Client restores these
        /// into its local `handle_mappings` mirror so the resolver can
        /// resolve those refs at apply time. Without this, a resync /
        /// late-join client would drop those ops (`UnresolvedHandle`)
        /// while the server's resolver still succeeds — producing
        /// lockstep divergence for the first batch after
        /// rehydration.
        handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>,
    },
    /// Server confirmed a world subscription. Client mirrors the world
    /// into its local universe (with placeholder coords; the next
    /// `ReceiveUniverseSnapshot` overwrites with real state) and adds it
    /// to `assigned_worlds` so subsequent broadcasts for this world are
    /// applied to the local sim.
    ReceiveWorldSubscribed(WorldSubscribed),
    /// Server rejected a world subscription. Surfaces to the game layer
    /// as [`ClientOutput::WorldSubscriptionRejected`] so the UI can show
    /// a "world doesn't exist" message; no state change otherwise.
    ReceiveSubscribeRejected(SubscribeRejected),
    /// Server confirmed a world unsubscribe. Client drops the world
    /// from `assigned_worlds`. The client may keep the world in its
    /// local universe to avoid surprise data loss; subsequent
    /// resubscribe-and-resync rebuilds it cleanly.
    ReceiveWorldUnsubscribed(WorldUnsubscribed),
    /// Server disconnected.
    Disconnected,
}

/// Output events produced by the client subsystem.
#[derive(Debug, Clone)]
pub enum ClientOutput {
    /// Request segment data from game (game should fetch and call LoadSegment).
    NeedSegment { segment_id: SegmentId },
    /// Client is ready (all segments loaded, initial tick synced).
    Ready,
    /// Send tick acknowledgment to server.
    SendTickAck { tick: Ticks },
    /// Send a mutation request to the server.
    SendSegmentMutationRequest(SegmentMutationRequest),
    /// A mutation we requested was accepted and scheduled by the server.
    SegmentMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
    },
    /// A mutation we requested was rejected by the server.
    SegmentMutationRejected {
        request_id: u64,
        error: SegmentMutationErrorKind,
    },
    /// A mutation was applied at this tick (includes ID mappings).
    SegmentMutationApplied(Box<AppliedSegmentMutation>),
    /// Send a power-topology request to the server.
    SendWorldMutationRequest(WorldMutationRequest),
    /// Withdraw a previously-scheduled mutation (segment or
    /// power-topology family — the handle distinguishes). Emitted by
    /// [`crate::WorldMutator::cancel`]. Server gates the wire
    /// cancel on originator ownership (non-originator and server-origin
    /// cancels are silently dropped) and broadcasts `Cancelled`
    /// on success.
    SendCancelScheduledMutation(CancelScheduledMutation),
    /// A power-topology request we submitted was accepted and scheduled.
    WorldMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
    },
    /// A power-topology request we submitted was rejected.
    WorldMutationRejected {
        request_id: u64,
        error: WorldMutationErrorKind,
    },
    /// A power-topology request was applied at this tick (includes id mappings).
    WorldMutationApplied(Box<AppliedWorldMutation>),
    /// A scheduled mutation (segment or power-topology) was cancelled
    /// before its `apply_at_tick`. Emitted to every client — originators
    /// tear down any locally-shown ghost; non-originators roll back any
    /// pre-apply animation. `reason` distinguishes server-initiated
    /// cancels (e.g. construction-drone pickup) from client-initiated.
    Cancelled {
        handle: ScheduledMutationHandle,
        reason: CancellationReason,
    },
    /// Tick completed locally.
    TickCompleted { tick: Ticks },
    /// Local per-world hash diverged from an authoritative checksum
    /// broadcast in `ServerTick::world_checksums`, or the client did not
    /// recognize a world the server checksummed. Game layer should
    /// forward this to the server as `ServerInput::ClientRequestResync
    /// { at_tick, local_checksum }` so the server ships a fresh
    /// `UniverseSnapshot`. `local_checksum` is `Some(hash)` on a hash
    /// mismatch and `None` on structural divergence (the client doesn't
    /// know about the world at all). The client auto-rate-limits: no
    /// further `RequestResync` outputs fire until the snapshot arrives
    /// and clears the in-flight flag.
    RequestResync {
        at_tick: Ticks,
        local_checksum: Option<u64>,
    },
    /// A render-overlay-tracked op's predicted result didn't match the
    /// authoritative `OpResult` from `AppliedSegmentMutation.op_results`.
    /// UI should rebase: drop the optimistic display, re-render
    /// against the authoritative state. Emitted at most once per
    /// in-flight `(request_id, op_index)` — the overlay entry is
    /// dropped immediately so no further mismatch fires for the same
    /// pair. The `predicted` and `authoritative` payloads are
    /// included for UI correction (e.g. show "items returned" when
    /// the local pull predicted more than was actually available).
    PendingResultMismatch {
        request_id: u64,
        op_index: u32,
        predicted: crate::overlay::OpPrediction,
        authoritative: factory_protocol::mutation::OpResult,
    },
    /// A render-overlay-tracked op had a corresponding entry in
    /// `AppliedSegmentMutation.operation_failures` — the op didn't apply,
    /// so there's no `OpResult` to compare against and the
    /// prediction is unconditionally invalid. UI should drop any
    /// optimistic display; the `failure` payload mirrors the wire
    /// failure record. Emitted at most once per `(request_id,
    /// op_index)`; overlay entry is dropped immediately.
    PendingOpFailedAtApply {
        request_id: u64,
        op_index: u32,
        failure: factory_protocol::mutation::OperationFailureInfo,
    },
    /// Send a world-subscribe request to the server. Emitted by
    /// [`NetworkedClient::subscribe_world`]; the embedder forwards
    /// the wire message to the server and routes the resulting
    /// [`ClientInput::ReceiveWorldSubscribed`] (or
    /// [`ClientInput::ReceiveSubscribeRejected`]) back into the client.
    SendSubscribeWorld(SubscribeWorld),
    /// Send a world-unsubscribe request to the server.
    SendUnsubscribeWorld(UnsubscribeWorld),
    /// A world subscription was rejected by the server. UI surface for
    /// "world doesn't exist". The matching `ClientRequestId` lets the
    /// game layer correlate with the original
    /// [`Self::SendSubscribeWorld`] it dispatched.
    WorldSubscriptionRejected {
        request_id: ClientRequestId,
        world_id: WorldId,
        reason: SubscribeRejectionReason,
    },
}

/// Sim-only state carried alongside the `Universe` inside
/// [`NetworkedClient`]. Does **not** own the render caches — those live on
/// [`ClientServices`] as a sibling field so Phase 1 (sim advance) can mutate
/// `SimState` + `Universe` without touching the render caches that Phase 2
/// (apply commits) and Phase 3 (render reads) need.
pub struct SimState {
    /// Current state.
    pub(crate) state: ClientState,
    /// Segments pending load (networked mode only).
    pub(crate) pending_segments: Vec<SegmentId>,
    /// Per-sim-state request tracking (pending table, id counter,
    /// scheduled mutations, scheduled power-topology requests) shared by
    /// every wire family. Grouped so downstream facades
    /// ([`ClientWorldMut`], [`crate::WorldMutator`]) carry one
    /// lifetime-bound borrow instead of one per field.
    pub(crate) requests: ClientRequestBookkeeping,
    /// Set when `handle_tick` detected a checksum mismatch and emitted a
    /// `RequestResync` output. Suppresses further resync requests until a
    /// `UniverseSnapshot` arrives (which clears the flag in
    /// `handle_world_snapshot`). Rate-limit fallback so a persistent
    /// desync can't spam the server.
    pub(crate) awaiting_resync: bool,
    /// The server-assigned identity of this client, if known.
    ///
    /// Networked consumers call [`NetworkedClient::set_client_id`] after
    /// receiving `ServerWelcome` so subsequent `SegmentMutationScheduled`
    /// broadcasts can be matched strictly against this id. Until set,
    /// the client falls back to "any `Client(_)` origin" matching, which
    /// is correct for listen-host (single-client sessions) but risks
    /// cross-client `request_id` false-positives under networked
    /// multi-player — the transport layer SHOULD set it at welcome-time.
    pub(crate) my_client_id: Option<factory_protocol::ClientId>,
    /// Scratch buffer reused by `post_tick_sync` to iterate worlds for APB
    /// sync without allocating a fresh `Vec` each tick.
    pub(crate) world_sync_scratch: Vec<WorldId>,
    /// Worlds the server assigned to this client at welcome time. May be a
    /// proper subset of [`NetworkedClient::worlds`], which lists every world
    /// in the universe. Multi-tenant servers use the welcome echo to tell
    /// each client which subset they own.
    pub(crate) assigned_worlds: Vec<WorldId>,
    /// Monotonic counter for [`ClientRequestId`] allocation on
    /// connection-scoped RPCs (subscribe / unsubscribe). Each call to
    /// [`NetworkedClient::subscribe_world`] /
    /// [`NetworkedClient::unsubscribe_world`] picks the next value and
    /// echoes it on the wire so the matching ack/reject can be
    /// correlated. Distinct from the segment-scoped `next_request_id`
    /// inside `requests` (which sits on a different lifetime — segment
    /// generation rolls invalidate it).
    pub(crate) next_client_request_id: u64,
    /// Defense-1 cursor for the per-universe monotonic
    /// [`factory_protocol::EnvelopedMessage::wire_seq`] counter.
    /// Initialised to `0` (the never-emitted value) at construction;
    /// `apply_drone_outputs` drops any envelope whose `wire_seq <=
    /// last_applied_wire_seq` and advances the cursor on every
    /// processed message — see `docs/claude/drone-subsystem.md` §6.
    ///
    /// On snapshot rehydrate the cursor is reseeded from
    /// `UniverseSnapshot.wire_seq` (Phase 1.5G) so post-snapshot
    /// stale wire emissions are caught.
    pub(crate) last_applied_wire_seq: u32,
    /// Set of request IDs the server has explicitly cancelled,
    /// keyed by `RequestId`, valued by the local tick the
    /// cancellation was admitted. Populated by
    /// `apply_drone_outputs` from
    /// `DroneSegmentOutputs.cancellations`. Consulted by the
    /// pending-request revalidation check at wire ingest — any
    /// drone-output message whose `request_id` is in the set is
    /// dropped (the cancellation phantom: server cancelled the
    /// request, but a stale wire event for it slipped through).
    ///
    /// Tick-window GC drops entries older than
    /// `LIVENESS_TIMEOUT_TICKS` so the set bounds at the same
    /// scale the rest of the wire-protocol GC operates at — well
    /// past the longest plausible in-flight time.
    ///
    /// Cleared on `from_snapshot` rehydrate (the snapshot's
    /// `wire_seq` reseeds the cursor; any stale post-snapshot
    /// emission is rejected by the cursor before reaching the
    /// pending-request check anyway).
    pub(crate) cancelled_requests: std::collections::BTreeMap<factory_types::RequestId, Ticks>,
}

impl SimState {
    /// Allocates the next [`ClientRequestId`] for client-originated
    /// world-subscription requests. Wraps on overflow — request ids
    /// only need to be unique within an in-flight window.
    pub(crate) fn alloc_client_request_id(&mut self) -> ClientRequestId {
        let id = ClientRequestId(self.next_client_request_id);
        self.next_client_request_id = self.next_client_request_id.wrapping_add(1);
        id
    }
}

/// Owns a [`SimHost`](factory_core::SimHost) + [`SimState`] + [`ClientServices`]
/// as three disjoint top-level fields. This shape lets [`Self::tick_sim`] (sim
/// advance) and [`Self::sync_render_caches`] (cache sync) hold disjoint `&mut`
/// borrows, and lets render code hold `&ClientServices` via [`Self::render_view`].
pub struct NetworkedClient {
    host: factory_core::SimHost,
    sim_state: SimState,
    services: ClientServices,
}

/// Transient bundle of `&mut Universe + &mut ClientServices` for the few
/// remaining single-segment cache-sync paths (e.g.
/// [`ClientView::commit_segment_batch`] and
/// [`ClientView::apply_commit_cache_effects`]).
///
/// The full three-phase tick path lives on [`NetworkedClient::tick_sim`] /
/// [`NetworkedClient::sync_render_caches`] and bypasses `ClientView` entirely.
/// Constructed by [`NetworkedClient::view_mut`] and by
/// `factory-host::ListenHost::client_view`.
pub struct ClientView<'a> {
    universe: &'a mut Universe,
    services: &'a mut ClientServices,
}

impl NetworkedClient {
    /// Creates a new networked client (starts in `AwaitingWelcome` state).
    ///
    /// Constructs a client-mirror [`Universe`] (`Universe::new_client`),
    /// so [`Universe::run`] does not advance drone-network scheduler
    /// state — drone outputs arrive on the wire and apply through the
    /// `Universe::ingest_*` siblings before each tick. See
    /// `docs/claude/drone-subsystem.md` §2 for the design.
    ///
    /// `new_standalone` keeps server-mode for in-process / listen-host
    /// embedders that own a server-authoritative universe locally.
    pub fn new() -> Self {
        Self {
            host: factory_core::SimHost::new(Universe::new_client()),
            sim_state: SimState {
                state: ClientState::AwaitingWelcome,
                pending_segments: Vec::new(),
                requests: ClientRequestBookkeeping::default(),
                awaiting_resync: false,
                my_client_id: None,
                world_sync_scratch: Vec::new(),
                assigned_worlds: Vec::new(),
                next_client_request_id: 0,
                last_applied_wire_seq: 0,
                cancelled_requests: std::collections::BTreeMap::new(),
            },
            services: ClientServices::new(),
        }
    }

    /// Constructs a standalone `NetworkedClient` in `Running` state without
    /// going through the networked welcome handshake.
    ///
    /// Auto-allocates a single starting world at `WorldId(0)` so test
    /// fixtures can immediately mint segments. This is a **test-only**
    /// shim for exercising client-sidecar behavior without a server; it
    /// does NOT route mutations through the server tick path, so it is
    /// NOT appropriate for gameplay. Use `factory_host::ListenHost` for
    /// single-player, which wraps a standalone client plus an
    /// authoritative `ServerSubsystem` against one shared `Universe`.
    pub fn new_standalone() -> Self {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        Self {
            host: factory_core::SimHost::new(universe),
            sim_state: SimState {
                state: ClientState::Running,
                pending_segments: Vec::new(),
                requests: ClientRequestBookkeeping::default(),
                awaiting_resync: false,
                my_client_id: None,
                world_sync_scratch: Vec::new(),
                // Pre-populate assigned_worlds with the auto-allocated
                // world so standalone callers can discover it via the
                // same accessor a networked client would use after
                // welcome.
                assigned_worlds: vec![world],
                next_client_request_id: 0,
                last_applied_wire_seq: 0,
                cancelled_requests: std::collections::BTreeMap::new(),
            },
            services: ClientServices::new(),
        }
    }

    /// Sets this client's server-assigned identity. Transport layers
    /// should call this after receiving the initial `ServerWelcome` (or
    /// equivalent) so subsequent `SegmentMutationScheduled` broadcasts match
    /// strictly against this id — closing the cross-client
    /// `request_id = 0` collision that would otherwise let one client's
    /// broadcast accidentally claim another client's pending entry with
    /// the same id value.
    ///
    /// Listen-host sets this automatically to `LISTEN_HOST_LOCAL_CLIENT`;
    /// standalone/offline tests can leave it unset (single-client
    /// sessions have no cross-client collisions to worry about).
    pub fn set_client_id(&mut self, id: factory_protocol::ClientId) {
        self.sim_state.my_client_id = Some(id);
    }

    /// Returns the server-assigned identity of this client, if set via
    /// [`Self::set_client_id`].
    pub fn client_id(&self) -> Option<factory_protocol::ClientId> {
        self.sim_state.my_client_id
    }

    /// Returns a transient [`ClientView`] for single-segment cache-sync paths.
    pub fn view_mut(&mut self) -> ClientView<'_> {
        ClientView {
            universe: self.host.universe_mut(),
            services: &mut self.services,
        }
    }

    /// Phase 3 (render reads): returns a `&self`-flavoured view over the
    /// render caches for the rendering layer. Disjoint from
    /// [`Self::tick_sim`] / [`Self::sync_render_caches`] (both `&mut self`),
    /// so the borrow checker statically prevents rendering from racing
    /// with sim advance or cache sync.
    ///
    /// # Borrow shape
    ///
    /// Holding a [`RenderView`] borrows the client immutably; you cannot
    /// call `tick_sim` (which takes `&mut self`) until the view is dropped.
    /// This compile-fail doctest pins the invariant:
    ///
    /// ```compile_fail
    /// use factory_client::NetworkedClient;
    /// let mut client = NetworkedClient::new_standalone();
    /// let view = client.render_view();
    /// let _ = client.tick_sim(); // borrow-checker error: client borrowed immutably by `view`
    /// drop(view);
    /// ```
    pub fn render_view(&self) -> RenderView<'_> {
        RenderView::new(&self.services)
    }

    /// Returns disjoint `&mut` borrows of the three top-level fields. Used
    /// internally and by `factory-host::ListenHost` to thread into Phase 2
    /// helpers that take the three borrows as separate parameters.
    pub fn split_mut(
        &mut self,
    ) -> (
        &mut factory_core::SimHost,
        &mut SimState,
        &mut ClientServices,
    ) {
        (&mut self.host, &mut self.sim_state, &mut self.services)
    }

    /// Decomposes into the three owned sub-pieces. Used by the
    /// concurrent wrapper's `from_inner` to project them into separate
    /// locks. Pair with [`Self::from_parts`].
    #[doc(hidden)]
    pub fn into_parts(self) -> (factory_core::SimHost, SimState, ClientServices) {
        (self.host, self.sim_state, self.services)
    }

    /// Reverse of [`Self::into_parts`]. Used by the concurrent wrapper's
    /// `into_inner` to reassemble after dropping the locks.
    #[doc(hidden)]
    pub fn from_parts(
        host: factory_core::SimHost,
        sim_state: SimState,
        services: ClientServices,
    ) -> Self {
        Self {
            host,
            sim_state,
            services,
        }
    }

    /// Phase 1 (sim advance): drain mutations scheduled at the next tick
    /// boundary, run `Universe::run`, and return per-tick wire outputs.
    /// Does **not** touch [`ClientServices`] — call
    /// [`Self::sync_render_caches`] afterwards to push segment-level dirty
    /// bitmap state into the render caches.
    pub fn tick_sim(&mut self) -> Vec<ClientOutput> {
        tick_sim_inner(&mut self.host, &mut self.sim_state)
    }

    /// Phase 2 (sync render caches): walk segment dirty + removed bitmaps
    /// (set during Phase 1) plus post-tick executed/satisfaction state, and
    /// push the deltas into the render caches. Borrows `&Universe + &mut
    /// SimState + &mut ClientServices` — disjoint from the Phase-1
    /// `&mut Universe + &mut SimState` shape.
    ///
    /// Phase 2 holds `&Universe` at the borrow level, but each per-segment
    /// sync briefly acquires the segment's `Arc<Mutex<Segment>>` via
    /// interior mutability (dirty-bitmap walks, factory / fluid-buffer cache
    /// resync, post-tick `sync_entities`). Future MT designs must serialize
    /// Phase 2 against any other path that holds the same segment lock.
    pub fn sync_render_caches(&mut self) {
        sync_render_caches_inner(&self.host, &mut self.sim_state, &mut self.services);
    }

    /// Returns a world-scoped read facade (core reads + cache reads). Returns
    /// `None` if `id` is unknown.
    pub fn world(&self, id: WorldId) -> Option<ClientWorldRef<'_>> {
        let core = self.host.universe().world(id)?;
        Some(ClientWorldRef::new(core, &self.services))
    }

    /// Returns a world-scoped mutation facade. Returns `None` if `id` is
    /// unknown.
    ///
    /// The returned facade holds disjoint borrows of the client's
    /// request-bookkeeping fields so `client.world_mut(id)?.mutations()`
    /// can submit segment mutations and power-topology requests for this
    /// world.
    pub fn world_mut(&mut self, id: WorldId) -> Option<ClientWorldMut<'_>> {
        let core = self.host.universe_mut().world_mut(id)?;
        Some(ClientWorldMut::new(
            core,
            &mut self.services,
            &mut self.sim_state.requests,
        ))
    }

    /// Returns a world-scoped observation read facade. Returns `None` if `id`
    /// is unknown.
    pub fn observation(&self, id: WorldId) -> Option<ObservationRef<'_>> {
        let universe = self.host.universe();
        universe.world(id)?;
        Some(ObservationRef::new(&self.services, universe, id))
    }

    /// Returns a world-scoped observation mutation facade. Returns `None` if
    /// `id` is unknown.
    pub fn observation_mut(&mut self, id: WorldId) -> Option<ObservationMut<'_>> {
        self.host.universe().world(id)?;
        Some(ObservationMut::new(
            &mut self.services,
            self.host.universe_mut(),
            id,
        ))
    }

    /// Returns a reference to the underlying `SimHost`.
    pub fn host(&self) -> &factory_core::SimHost {
        &self.host
    }

    /// Returns a mutable reference to the underlying `SimHost`.
    ///
    /// Used by `factory-host::ListenHost` to construct transient `ServerView`s
    /// over the client's universe without duplicating `Universe` ownership.
    pub fn host_mut(&mut self) -> &mut factory_core::SimHost {
        &mut self.host
    }

    /// Returns a reference to the underlying `SimState` sidecar.
    pub fn sidecar(&self) -> &SimState {
        &self.sim_state
    }

    /// Returns a mutable reference to the underlying `SimState` sidecar.
    pub fn sidecar_mut(&mut self) -> &mut SimState {
        &mut self.sim_state
    }

    /// Returns the current state.
    pub fn state(&self) -> ClientState {
        self.sim_state.state.clone()
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.host.universe().current_tick()
    }

    // -------------------------------------------------------------------------
    // Research
    // -------------------------------------------------------------------------

    /// Drains all accumulated research points, resetting the accumulator.
    pub fn drain_research(&mut self) -> DenseMap<ResearchTypeId, u64> {
        self.host.universe_mut().drain_research()
    }

    /// Returns the current accumulated research points without draining.
    pub fn research_accumulated(&self) -> &DenseMap<ResearchTypeId, u64> {
        self.host.universe().research_accumulated()
    }

    /// Returns accumulated points for a specific research type.
    pub fn research_points(&self, research_type: ResearchTypeId) -> u64 {
        self.host.universe().research_points(research_type)
    }

    // -------------------------------------------------------------------------
    // Research Caps
    // -------------------------------------------------------------------------

    /// Sets a cap for a research type. Factories producing that type are
    /// output-blocked when accumulated >= cap.
    pub fn set_research_cap(&mut self, rt: ResearchTypeId, cap: u64) {
        self.host.universe_mut().set_research_cap(rt, cap);
    }

    /// Removes a cap for a research type, unblocking any blocked factories.
    pub fn remove_research_cap(&mut self, rt: ResearchTypeId) {
        self.host.universe_mut().remove_research_cap(rt);
    }

    /// Returns the cap for a research type, or None if uncapped.
    pub fn research_cap(&self, rt: ResearchTypeId) -> Option<u64> {
        self.host.universe().research_cap(rt)
    }

    /// Returns all research caps.
    pub fn research_caps(&self) -> &DenseMap<ResearchTypeId, u64> {
        self.host.universe().research_caps()
    }

    /// Returns true if a research type is currently at or above its cap.
    pub fn is_research_capped(&self, rt: ResearchTypeId) -> bool {
        self.host.universe().is_research_capped(rt)
    }

    /// Returns a reference to the universe.
    pub fn universe(&self) -> &Universe {
        self.host.universe()
    }

    /// Iterates all world IDs in insertion order. Lists every world in this
    /// client's local universe replica — distinct from
    /// [`Self::assigned_worlds`], which is the subset the server actually
    /// granted this client at welcome time.
    pub fn worlds(&self) -> impl Iterator<Item = WorldId> + '_ {
        self.host.universe().worlds()
    }

    /// Returns the worlds the server assigned to this client at welcome time.
    /// Empty for clients that have not yet received `ServerWelcome`.
    ///
    /// Differs from [`Self::worlds`]: a multi-tenant server may give each
    /// client a strict subset of the universe, and this accessor surfaces
    /// that subset for world-selection UI without forcing clients to
    /// introspect the full universe.
    pub fn assigned_worlds(&self) -> &[WorldId] {
        &self.sim_state.assigned_worlds
    }

    /// Returns a copy of the stack size configuration.
    pub fn stack_size_config(&self) -> StackSizeConfig {
        self.host.universe().stack_size_config().clone()
    }

    /// Replaces the stack size configuration.
    ///
    /// Avoids handing out `&mut StackSizeConfig` which would hold a
    /// `&mut SimState` borrow and block `tick()` for the reference's
    /// lifetime.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.host.universe_mut().set_stack_size_config(config);
    }

    /// Registers a new slot limit config and returns its ID.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.host.universe_mut().add_slot_limit_config(config)
    }

    /// Returns a copy of the slot limit config for the given ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<SlotLimitConfig> {
        self.host.universe().slot_limit_config(id).cloned()
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    pub fn set_slot_limit_config(
        &mut self,
        id: SlotLimitConfigId,
        config: SlotLimitConfig,
    ) -> bool {
        self.host.universe_mut().set_slot_limit_config(id, config)
    }

    /// Returns a reference to the client services.
    pub fn services(&self) -> &ClientServices {
        &self.services
    }

    /// Returns a mutable reference to the client services.
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.services
    }

    /// Re-syncs render caches for a batch of factories in one world after a
    /// power / fluid mutation performed via the core [`factory_core::world::WorldMut`]
    /// facade (e.g. from a listen-host forwarder).
    ///
    /// **Listen-host internal. Game clients must not call this directly.**
    /// Calling it without a matching core-facade mutation populates cache
    /// entries that disagree with universe state — a cache-consistency
    /// hazard, not a determinism hazard (the caches are render-only and
    /// don't feed back into the sim tick). Networked game clients submit
    /// power mutations via `world_mut(w)?.mutations().request_power_topology(...)`
    /// and receive auto cache-sync from the wire-apply pump; this helper
    /// exists only for the single-process listen-host bridge, which
    /// mutates synchronously and can't reach the pump.
    #[doc(hidden)]
    pub fn sync_factory_caches_after_mutation(
        &mut self,
        world: WorldId,
        affected_factories: &[FactoryRef],
    ) {
        self.services.sync_factory_caches_batch(
            self.host.universe_mut(),
            world,
            affected_factories,
        );
    }

    /// Re-syncs the active-power-buffer cache entry for `id` after a core
    /// [`factory_core::world::WorldMut`] mutation (e.g. detach / drain).
    /// **Listen-host internal.** See
    /// [`Self::sync_factory_caches_after_mutation`] for the rationale.
    #[doc(hidden)]
    pub fn sync_apb_cache_after_mutation(&mut self, world: WorldId, id: ActivePowerBufferId) {
        let tick = self.host.universe().current_tick();
        self.services
            .sync_single_active_power_buffer(world, id, self.host.universe_mut(), tick);
    }

    /// Drops the active-power-buffer cache entry for `id` after a core
    /// [`factory_core::world::WorldMut`] removal. **Listen-host internal.**
    /// See [`Self::sync_factory_caches_after_mutation`] for the rationale.
    #[doc(hidden)]
    pub fn drop_apb_cache_after_removal(&mut self, world: WorldId, id: ActivePowerBufferId) {
        self.services.unobserve_active_power_buffer(world, id);
        if let Some(cache) = self.services.active_power_buffer_cache_opt_mut(world) {
            cache.remove(id);
        }
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ClientInput) -> Vec<ClientOutput> {
        match input {
            ClientInput::ReceiveWelcome {
                assigned_segments,
                assigned_worlds,
                initial_tick: _, // TODO(netcode): Use initial_tick to sync universe tick counter on mid-session join
            } => self.handle_welcome(assigned_segments, assigned_worlds),
            ClientInput::LoadSegment {
                segment_id,
                segment,
            } => self.handle_load_segment(segment_id, *segment),
            ClientInput::ReceiveTick {
                tick,
                drone_outputs,
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums,
            } => self.handle_tick(
                tick,
                drone_outputs,
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums,
            ),
            ClientInput::ReceiveSegmentMutationScheduled(scheduled) => {
                self.handle_segment_mutation_scheduled(scheduled)
            }
            ClientInput::ReceiveSegmentMutationRejected(rejected) => {
                self.handle_segment_mutation_rejected(rejected)
            }
            ClientInput::ReceiveWorldMutationScheduled(scheduled) => {
                self.handle_world_mutation_scheduled(scheduled)
            }
            ClientInput::ReceiveWorldMutationRejected(rejected) => {
                self.handle_world_mutation_rejected(rejected)
            }
            ClientInput::ReceiveCancelled(msg) => self.handle_cancelled(msg),
            ClientInput::ReceiveUniverseSnapshot {
                snapshot,
                pending_segment_mutations,
                pending_world_mutations,
                handle_id_mappings,
            } => self.handle_world_snapshot(
                *snapshot,
                pending_segment_mutations,
                pending_world_mutations,
                handle_id_mappings,
            ),
            ClientInput::ReceiveWorldSubscribed(ack) => {
                handle_world_subscribed_inner(self.host.universe_mut(), &mut self.sim_state, ack)
            }
            ClientInput::ReceiveSubscribeRejected(rej) => {
                handle_subscribe_rejected_inner(&mut self.sim_state, rej)
            }
            ClientInput::ReceiveWorldUnsubscribed(ack) => {
                handle_world_unsubscribed_inner(&mut self.sim_state, ack)
            }
            ClientInput::Disconnected => handle_disconnected_inner(&mut self.sim_state),
        }
    }

    /// Runs a tick locally without server input (offline/self-hosted mode).
    ///
    /// Only works when state is `Running`. Returns `TickCompleted` output.
    /// Does not produce `SendTickAck` since there is no server.
    pub fn tick(&mut self) -> Vec<ClientOutput> {
        let outputs = self.tick_sim();
        self.sync_render_caches();
        outputs
    }

    // === Direct Segment/Network Management (Offline Mode) ===

    // === Entity Query Methods ===

    // === Segment Queries ===

    // === Power Network Queries ===

    // === Fluid Network Management ===

    // === Fluid Node Management ===

    // === Fluid Tank Management (Node-based) ===

    // === Fluid Passive Source Management ===

    // === Fluid Factory Port Connection ===

    // === Storage Access ===

    // === Factory Buffer Access ===

    // === Power Mutation Methods ===

    // === Energy Buffer Management ===

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    // === Render Cache Access ===

    // === Segment Management ===

    // === Drone Network Management ===

    /// Adds a drone network and returns its ID.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        self.host.universe_mut().add_drone_network()
    }

    /// Registers a transport cost config and returns its ID.
    pub fn add_transport_cost_config(
        &mut self,
        config: factory_core::drone::TransportCostConfig,
    ) -> TransportCostConfigId {
        self.host.universe_mut().add_transport_cost_config(config)
    }

    /// Replaces the transport cost config at the given ID.
    ///
    /// All networks sharing this config ID see the change immediately.
    /// Returns `true` if the ID was valid.
    pub fn set_transport_cost_config(
        &mut self,
        id: TransportCostConfigId,
        config: factory_core::drone::TransportCostConfig,
    ) -> bool {
        self.host
            .universe_mut()
            .set_transport_cost_config(id, config)
    }

    /// Sets the transport cost config ID for a drone network.
    ///
    /// Switches which config the network uses for cost calculations.
    pub fn set_drone_network_transport_cost_config(
        &mut self,
        network_id: DroneNetworkId,
        config_id: TransportCostConfigId,
    ) {
        self.host
            .universe_mut()
            .set_drone_network_transport_cost_config(network_id, config_id)
    }

    /// Adds a drone network with a specific transport cost config.
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        self.host
            .universe_mut()
            .add_drone_network_with_config(transport_cost_config_id)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.host.universe().drone_network_count()
    }

    // === Private Implementation ===

    fn handle_segment_mutation_scheduled(
        &mut self,
        scheduled: SegmentMutationScheduled,
    ) -> Vec<ClientOutput> {
        let (overlay, pending_constructions) = self.services.split_overlay_and_pending_mut();
        handle_segment_mutation_scheduled_inner(
            &mut self.sim_state,
            overlay,
            pending_constructions,
            scheduled,
        )
    }

    fn handle_segment_mutation_rejected(
        &mut self,
        rejected: SegmentMutationRejected,
    ) -> Vec<ClientOutput> {
        let (overlay, pending_constructions) = self.services.split_overlay_and_pending_mut();
        handle_segment_mutation_rejected_inner(
            &mut self.sim_state,
            overlay,
            pending_constructions,
            rejected,
        )
    }

    fn handle_world_mutation_scheduled(
        &mut self,
        scheduled: WorldMutationScheduled,
    ) -> Vec<ClientOutput> {
        handle_world_mutation_scheduled_inner(&mut self.sim_state, scheduled)
    }

    fn handle_cancelled(&mut self, msg: Cancelled) -> Vec<ClientOutput> {
        let (overlay, pending_constructions) = self.services.split_overlay_and_pending_mut();
        handle_cancelled_inner(&mut self.sim_state, overlay, pending_constructions, msg)
    }

    fn handle_world_mutation_rejected(
        &mut self,
        rejected: WorldMutationRejected,
    ) -> Vec<ClientOutput> {
        handle_world_mutation_rejected_inner(&mut self.sim_state, rejected)
    }

    fn handle_world_snapshot(
        &mut self,
        snapshot: UniverseSnapshot,
        pending_segment_mutations: Vec<SegmentMutationScheduled>,
        pending_world_mutations: Vec<WorldMutationScheduled>,
        handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>,
    ) -> Vec<ClientOutput> {
        handle_world_snapshot_inner(
            &mut self.host,
            &mut self.sim_state,
            &mut self.services,
            snapshot,
            pending_segment_mutations,
            pending_world_mutations,
            handle_id_mappings,
        )
    }

    fn handle_welcome(
        &mut self,
        assigned_segments: Vec<SegmentId>,
        assigned_worlds: Vec<WorldId>,
    ) -> Vec<ClientOutput> {
        handle_welcome_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            assigned_segments,
            assigned_worlds,
        )
    }

    /// Submits a world-subscribe request to the server. Allocates a
    /// fresh [`ClientRequestId`] and emits the wire payload as
    /// [`ClientOutput::SendSubscribeWorld`]; returns the request id so
    /// the caller can correlate with the eventual
    /// [`ClientInput::ReceiveWorldSubscribed`] /
    /// [`ClientInput::ReceiveSubscribeRejected`].
    pub fn subscribe_world(&mut self, world_id: WorldId) -> (ClientRequestId, Vec<ClientOutput>) {
        let request_id = self.sim_state.alloc_client_request_id();
        let request = SubscribeWorld {
            request_id,
            world_id,
        };
        (request_id, vec![ClientOutput::SendSubscribeWorld(request)])
    }

    /// Sibling of [`Self::subscribe_world`] for unsubscribing. Returns
    /// the [`ClientRequestId`] for correlation with the eventual
    /// [`ClientInput::ReceiveWorldUnsubscribed`].
    pub fn unsubscribe_world(&mut self, world_id: WorldId) -> (ClientRequestId, Vec<ClientOutput>) {
        let request_id = self.sim_state.alloc_client_request_id();
        let request = UnsubscribeWorld {
            request_id,
            world_id,
        };
        (
            request_id,
            vec![ClientOutput::SendUnsubscribeWorld(request)],
        )
    }

    fn handle_load_segment(
        &mut self,
        segment_id: SegmentId,
        segment: Segment,
    ) -> Vec<ClientOutput> {
        handle_load_segment_inner(&mut self.host, &mut self.sim_state, segment_id, segment)
    }

    fn handle_tick(
        &mut self,
        _tick: Ticks, // TODO(netcode): Validate server tick matches expected next tick
        drone_outputs: DroneSegmentOutputs,
        segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
        world_mutations_applied: Arc<[AppliedWorldMutation]>,
        world_checksums: Arc<[(WorldId, u64)]>,
    ) -> Vec<ClientOutput> {
        if !matches!(self.sim_state.state, ClientState::Running) {
            return vec![];
        }

        let mut outputs =
            handle_tick_sim_phase_inner(&mut self.host, &mut self.sim_state, drone_outputs);
        sync_render_caches_inner(&self.host, &mut self.sim_state, &mut self.services);
        let (overlay, pending_constructions) = self.services.split_overlay_and_pending_mut();
        outputs.extend(handle_tick_post_sync_phase_inner(
            &self.host,
            &mut self.sim_state,
            overlay,
            pending_constructions,
            segment_mutations_applied,
            world_mutations_applied,
            world_checksums,
        ));
        outputs
    }
}

impl Default for NetworkedClient {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> ClientView<'a> {
    /// Constructs a `ClientView` from disjoint `&mut Universe` and
    /// `&mut ClientServices` borrows.
    pub fn new(universe: &'a mut Universe, services: &'a mut ClientServices) -> Self {
        Self { universe, services }
    }

    /// Applies an owned [`SegmentMutationBatch`] and synchronizes
    /// render caches same-frame.
    ///
    /// Even when `batch.is_empty()`, the cache pump still runs: prior
    /// immediate-op edits in the same frame may have set dirty bits on
    /// `Segment::cache_tracking` that need to flush before the next
    /// render. Don't skip the pump on empty batches.
    ///
    /// [`SegmentMutationBatch`]: factory_core::world::mutation::SegmentMutationBatch
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch(
        &mut self,
        segment_id: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        let result = self.universe.commit_segment_batch(segment_id, batch);
        self.pump_cache_for_commit(segment_id, &result);
        result
    }

    /// Post-commit cache pump for [`Self::commit_segment_batch`]. Walks
    /// the segment's `CacheTracking` bitmaps so any dirty / removed /
    /// buffer-IDs-changed signals from the just-applied commit propagate
    /// same-frame.
    fn pump_cache_for_commit(
        &mut self,
        segment_id: SegmentId,
        result: &Option<Result<CommitResult, CommitFailures>>,
    ) {
        if let Some(inner) = result.as_ref() {
            let commit: &CommitResult = match inner {
                Ok(r) => r,
                Err(cf) => &cf.partial_result,
            };
            mutation_pump::apply_commit_cache_effects_impl(
                self.universe,
                self.services,
                segment_id,
                commit,
            );
        }
    }

    /// Apply cache-effect consequences of a `CommitResult`. Public so the
    /// listen-host path can route server-originated commits back into the
    /// client cache without duplicating the logic here.
    pub fn apply_commit_cache_effects(&mut self, segment_id: SegmentId, commit: &CommitResult) {
        mutation_pump::apply_commit_cache_effects_impl(
            self.universe,
            self.services,
            segment_id,
            commit,
        );
    }
}

/// Free-fn body of [`NetworkedClient::tick_sim`] operating on disjoint
/// borrows of the bare sub-pieces. Lets future MT wrappers (and the
/// listen-host wrapper in `factory-host`) acquire one lock guard for the
/// sim slot (host + sim_state) and call into the same implementation
/// the single-threaded path uses — no borrow-shape drift between modes.
///
/// Public because `factory-host`'s `ListenHost::sync_render_caches`
/// reaches it via the same disjoint-borrow shape. Not for general use;
/// prefer the `&mut self` methods on `NetworkedClient` / `ListenHost`.
#[doc(hidden)]
pub fn tick_sim_inner(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
) -> Vec<ClientOutput> {
    if !matches!(sim_state.state, ClientState::Running) {
        return vec![];
    }

    mutation_pump::apply_scheduled_mutations_impl(
        host.universe_mut(),
        &mut sim_state.requests.scheduled_mutations,
        &mut sim_state.requests.handle_mappings,
        &mut sim_state.requests.handle_mapping_apply_ticks,
        &mut sim_state.requests.request_to_handle,
    );
    // Power-topology ops apply in the same pre-tick slot as segment
    // mutations. Segment mutations first so connect/disconnect ops
    // can see factories that a segment mutation just added (the
    // reverse order produces stale-ref warnings).
    mutation_pump::apply_scheduled_power_topology_impl(
        host.universe_mut(),
        &mut sim_state.requests.scheduled_power_topology,
        &mut sim_state.requests.request_to_handle,
    );

    let world_run_span =
        tracing::info_span!("world_run", tick = host.universe().current_tick()).entered();
    host.universe_mut().run();
    world_run_span.exit();

    let tick = host.universe().current_tick();
    vec![ClientOutput::TickCompleted { tick }]
}

/// Sim phase of [`NetworkedClient::handle_tick`] — the long-running
/// half. Touches `host` (universe.run + scheduled-mutation apply) and
/// `sim_state` (request bookkeeping). Disjoint from the post-sync
/// phase's borrows so the concurrent wrapper can hold the sim mutex
/// here and re-borrow for the post-sync phase without contention.
///
/// Applies `drone_outputs` (per-tick segment-targeted drone messages
/// from the server-authoritative scheduler) before `Universe::run`.
/// Each surviving message is pushed into the destination segment's
/// `incoming_*_write` queue via `Universe::ingest_*`, mirroring the
/// server-side `sync_drone_queues` push. The client's local
/// `Universe` cannot produce these on its own — the scheduler is
/// gated off in client-mirror mode (1.5B) and only the server runs
/// it. See `docs/claude/drone-subsystem.md` §5a for the apply
/// ordering contract.
#[doc(hidden)]
pub fn handle_tick_sim_phase_inner(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
    drone_outputs: DroneSegmentOutputs,
) -> Vec<ClientOutput> {
    apply_drone_outputs(host, sim_state, drone_outputs);
    tick_sim_inner(host, sim_state)
}

/// Iterates the per-tick drone-output Vecs in `drone_outputs` and
/// dispatches each `EnvelopedMessage` to the matching `Universe::ingest_*`
/// sibling, with two layers of validation (`docs/claude/drone-subsystem.md`
/// §6):
///
/// * **Wire-seq replay rejection:** drop messages whose
///   `wire_seq <= sim_state.last_applied_wire_seq`. Catches replays
///   and post-snapshot stale emissions. The cursor advances on
///   every message that survives both checks (and on
///   pending-request-revalidation drops too — those are a "this
///   message has been processed, final disposition: drop" outcome).
/// * **Pending-request revalidation:** drop messages whose
///   `request_id` is in `sim_state.cancelled_requests`. The
///   cancellation set is populated by `RequestCancelled` envelopes
///   the server emits from cancellation paths (today: station-
///   removal cleanup). Catches the cancellation phantom uniformly
///   regardless of whether the demander segment is local — the
///   wire-broadcast cancel set replaces the local-demander
///   `pending_requests` lookup that used to be best-effort under
///   partial-world subscription.
///
/// Cancellations are processed *first* so any subsequent same-tick
/// message for a cancelled request_id sees the set populated. With
/// in-order transport this case shouldn't naturally arise (the
/// server emits the cancel after the original events), but the
/// ordering is defensive.
///
/// Per-segment routing ABA (tombstoned-then-reused index) is
/// handled at `Universe::ingest_*` via the generation field —
/// separate layer, no overlap with the pending revalidation check.
fn apply_drone_outputs(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
    outputs: DroneSegmentOutputs,
) {
    if outputs.pickups.is_empty()
        && outputs.cargo.is_empty()
        && outputs.returns.is_empty()
        && outputs.dispatches.is_empty()
        && outputs.demand_expirations.is_empty()
        && outputs.cancellations.is_empty()
    {
        return;
    }

    // 1) Process cancellations first. Each cancel envelope passes
    //    the wire-seq cursor check, then records its request_id in
    //    `sim_state.cancelled_requests` so any later same-batch
    //    message with the same request_id is rejected by the
    //    pending-request check.
    let current_tick = host.universe().current_tick();
    for env in outputs.cancellations {
        if env.wire_seq <= sim_state.last_applied_wire_seq {
            warn!(
                "Dropping stale drone cancellation envelope: wire_seq={} <= cursor={}",
                env.wire_seq, sim_state.last_applied_wire_seq
            );
            continue;
        }
        sim_state
            .cancelled_requests
            .insert(env.payload.request_id, current_tick);
        sim_state.last_applied_wire_seq = env.wire_seq;
    }

    macro_rules! apply_kind {
        ($iter:expr, $kind_str:literal, $rid:expr, $ingest:ident) => {
            for env in $iter {
                if env.wire_seq <= sim_state.last_applied_wire_seq {
                    warn!(
                        "Dropping stale drone {} envelope: wire_seq={} <= cursor={}",
                        $kind_str, env.wire_seq, sim_state.last_applied_wire_seq
                    );
                    continue;
                }
                let request_id = $rid(&env.payload);
                if sim_state.cancelled_requests.contains_key(&request_id) {
                    warn!(
                        "Dropping drone {} for cancelled request {:?} (wire_seq={})",
                        $kind_str, request_id, env.wire_seq
                    );
                    sim_state.last_applied_wire_seq = env.wire_seq;
                    continue;
                }
                let universe = host.universe_mut();
                if !universe.$ingest(env.segment_id, env.payload) {
                    // Routing-layer drop: segment doesn't exist (orphan /
                    // tombstoned-then-reused). Cursor stays put — the
                    // routing layer caught it, not the wire-seq cursor.
                    warn!(
                        "Dropping drone {} for non-local segment {:?} (wire_seq={})",
                        $kind_str, env.segment_id, env.wire_seq
                    );
                    continue;
                }
                sim_state.last_applied_wire_seq = env.wire_seq;
            }
        };
    }

    apply_kind!(
        outputs.pickups,
        "pickup",
        |p: &CargoPickup| p.request_id,
        ingest_incoming_pickup
    );
    apply_kind!(
        outputs.cargo,
        "cargo",
        |c: &CargoDelivery| c.request_id,
        ingest_incoming_cargo
    );
    apply_kind!(
        outputs.returns,
        "return",
        |r: &DroneReturn| r.request_id,
        ingest_incoming_return
    );
    apply_kind!(
        outputs.dispatches,
        "dispatch",
        |d: &DispatchNotification| d.request_id,
        ingest_incoming_dispatch
    );
    apply_kind!(
        outputs.demand_expirations,
        "demand-expiration",
        |e: &DemandExpired| e.request_id,
        ingest_incoming_demand_expiration
    );

    // GC entries older than `LIVENESS_TIMEOUT_TICKS` so the set
    // bounds at the same scale the rest of the wire-protocol GC
    // operates at — well past the longest plausible in-flight
    // time. Cheap O(n) BTreeMap retain at the end of the apply
    // pass, since cancelled_requests is small in practice.
    let cutoff = current_tick.saturating_sub(factory_protocol::LIVENESS_TIMEOUT_TICKS);
    sim_state
        .cancelled_requests
        .retain(|_, &mut admitted_at| admitted_at >= cutoff);
}

/// Post-sync wire bookkeeping phase of [`NetworkedClient::handle_tick`].
/// Runs after `sync_render_caches_inner` finishes (services-write window
/// closed). Performs id-mapping drift detection,
/// `SegmentMutationApplied`/`WorldMutationApplied` emission, checksum desync
/// detection, and the conditional `SendTickAck`.
///
/// Takes `&SimHost` (not `&mut`) — this phase only reads the universe.
/// The borrow shape is intentional: a future reordering can't introduce
/// universe writes here without changing the signature.
#[doc(hidden)]
pub fn handle_tick_post_sync_phase_inner(
    host: &factory_core::SimHost,
    sim_state: &mut SimState,
    overlay: &mut crate::overlay::OverlayService,
    pending_constructions: &mut crate::pending_constructions::PendingConstructions,
    segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
    world_mutations_applied: Arc<[AppliedWorldMutation]>,
    world_checksums: Arc<[(WorldId, u64)]>,
) -> Vec<ClientOutput> {
    let mut outputs: Vec<ClientOutput> = Vec::new();

    // Cross-check every authoritative `AppliedSegmentMutation.id_mappings`
    // against the entry the client locally built in `handle_mappings`
    // at apply time. Mismatch is an early desync signal — lockstep
    // guarantees identical mappings across participants, so any
    // divergence means the client's local apply differed from the
    // server's. Trigger a resync immediately instead of waiting for
    // the next `CHECKSUM_INTERVAL_TICKS` cadence (checksum drift
    // eventually catches it, but often many ticks later — giving bad
    // state time to propagate via cross-batch refs).
    let mut id_mapping_drift = false;
    for applied in segment_mutations_applied.iter() {
        let Some(local) = sim_state.requests.handle_mappings.get(&applied.handle) else {
            // Client skipped inserting (apply failure locally) —
            // surfaced via the shared cross-batch resolver on later
            // batches as `UnresolvedHandle`. No extra action needed.
            continue;
        };
        let local_segment_mappings = match local {
            AppliedMappings::Segment { mappings, .. } => mappings,
            // The handle was inserted via a non-segment scope (shouldn't
            // happen for segment-mutation drift detection). Treat as
            // drift.
            _ => {
                warn!(
                    "Client id_mappings scope drift on handle {:?}: local non-segment; requesting resync",
                    applied.handle,
                );
                id_mapping_drift = true;
                continue;
            }
        };
        if local_segment_mappings != &applied.id_mappings {
            warn!(
                "Client id_mappings drift on handle {:?}: local != authoritative; requesting resync",
                applied.handle,
            );
            id_mapping_drift = true;
        }
    }
    if id_mapping_drift && !sim_state.awaiting_resync {
        let at_tick = host.universe().current_tick();
        let local_checksum = Some(host.universe().state_hash());
        sim_state.awaiting_resync = true;
        outputs.push(ClientOutput::RequestResync {
            at_tick,
            local_checksum,
        });
    }

    // Reconcile render-overlay predictions against the authoritative
    // `op_results` / `operation_failures` for each applied mutation.
    // For every overlay entry whose `(request_id, op_index)` lands
    // here:
    //   - If the op_index appears in `operation_failures`: the op
    //     didn't apply, so the prediction is unconditionally invalid.
    //     Drop the entry and emit `PendingOpFailedAtApply`.
    //   - Otherwise, consult `op_results[op_index]`. `Some(auth)`
    //     compared against the predicted value: match → drop silently,
    //     mismatch → drop and emit `PendingResultMismatch`. `None`
    //     for a tracked op is reachable from cache-vs-sim drift
    //     (factory port rebound, station slot count shrunk, buffer
    //     tombstoned — apply silently early-returns); log
    //     `tracing::warn!` and drop. Storage item ops always write
    //     a result on the in-bounds apply path, so this case is
    //     restricted to factory-buffer / station-slot ops.
    // Run before the `SegmentMutationApplied` emission so the UI sees overlay
    // teardown signals first; render order is up to the embedder.
    for applied in segment_mutations_applied.iter() {
        reconcile_overlay_with_applied(overlay, applied, &mut outputs);
        // Pending-construction entries don't need per-op
        // reconciliation — apply (success or per-op failure)
        // unconditionally ends the construction lifecycle. Drop the
        // whole batch's entries; the embedder's render loop picks up
        // the real entity from the cache on the next frame, or sees
        // the entry just disappear on per-op failure (existing
        // `PendingOpFailedAtApply` ClientOutput covers edge-triggered
        // hooks).
        let _dropped = pending_constructions.drop_request(applied.request_id);
    }

    // Emit SegmentMutationApplied outputs for each applied mutation (ID mapping confirmation).
    // The slice is owned by an `Arc<[_]>` so we clone each element on
    // emission rather than consuming the Arc — the per-client deep
    // clone that pre-bucketing avoided on the server side moves to the
    // single client that received this Arc, which is a 1× cost per
    // mutation regardless of how many clients the server fanned out to.
    for applied in segment_mutations_applied.iter() {
        outputs.push(ClientOutput::SegmentMutationApplied(Box::new(
            applied.clone(),
        )));
    }

    // Emit WorldMutationApplied outputs (pending-ID mapping confirmation).
    for applied in world_mutations_applied.iter() {
        outputs.push(ClientOutput::WorldMutationApplied(Box::new(
            applied.clone(),
        )));
    }

    // Desync detection: for each authoritative per-world checksum the
    // server broadcast this tick, hash the matching local world and
    // compare. Mismatch — or a server-named world the client doesn't
    // know about (structural divergence) — emits a single
    // `RequestResync` output; the client then suppresses further resync
    // requests (via `awaiting_resync`) until a `UniverseSnapshot`
    // arrives and clears the flag, so a persistent mismatch can't spam
    // the server.
    if !world_checksums.is_empty() && !sim_state.awaiting_resync {
        for &(world_id, server_hash) in world_checksums.iter() {
            let local_hash = host.universe().world_state_hash(world_id);
            let mismatch = local_hash != Some(server_hash);
            if mismatch {
                let at_tick = host.universe().current_tick();
                match local_hash {
                    Some(h) => warn!(
                        "Client-side desync detected at tick {} (world {:?}): \
                         local={:016x}, server={:016x}; requesting resync",
                        at_tick, world_id, h, server_hash
                    ),
                    None => warn!(
                        "Client-side structural divergence at tick {} (world {:?} \
                         not present locally, server={:016x}); requesting resync",
                        at_tick, world_id, server_hash
                    ),
                }
                sim_state.awaiting_resync = true;
                outputs.push(ClientOutput::RequestResync {
                    at_tick,
                    local_checksum: local_hash,
                });
                break; // one resync request per tick
            }
        }
    }

    // In networked mode, send ack — BUT suppress while awaiting a
    // resync snapshot. If the client keeps acking while desynced, a
    // pre-snapshot ack can fool the server into transitioning back to
    // Healthy before the snapshot arrives (or even if it's lost in
    // transit). Suppressing acks lets the server's
    // `LIVENESS_TIMEOUT_TICKS` drift check fire cleanly when the
    // snapshot is lost, and the first post-snapshot ack (after
    // `handle_world_snapshot_inner` clears the flag) is the genuine
    // signal that the client is back in sync.
    if !sim_state.awaiting_resync {
        outputs.push(ClientOutput::SendTickAck {
            tick: host.universe().current_tick(),
        });
    }

    outputs
}

/// Reconcile every overlay entry whose `(request_id, op_index)`
/// appears in `applied`. Failures (op_index in `operation_failures`)
/// drop the entry and emit `PendingOpFailedAtApply`. Successes
/// (`op_results[op_index] = Some(auth)`) compare against the
/// prediction: match → silent drop, mismatch → drop and emit
/// `PendingResultMismatch`. Result-producing predicted ops with
/// `op_results[op_index] = None` are a bug — debug_assert.
///
/// Walks `applied.operations.len()` regardless of overlay
/// participation (typically O(small batch size)); the per-op
/// overlay lookup is O(log n) via the `BTreeMap`. Tighter
/// indexing is possible later if profiling shows it.
///
/// Public so `factory-host`'s listen-host symmetry hook can drive
/// the same reconciliation against the embedded client's overlay
/// after the in-process server applies a mutation. See
/// [`ListenHost::tick`](../../factory_host/struct.ListenHost.html#method.tick).
pub fn reconcile_overlay_with_applied(
    overlay: &mut crate::overlay::OverlayService,
    applied: &AppliedSegmentMutation,
    outputs: &mut Vec<ClientOutput>,
) {
    use crate::overlay::RequestKey;

    let request_id = applied.request_id;
    // Cross-client `request_id` collision guard: each client's
    // counter starts at 0, so the (request_id, op_index) key of a
    // broadcast `AppliedSegmentMutation` may collide with our own pending
    // overlay entry from a different submission. Only proceed if
    // the overlay's bound handle for this request_id matches the
    // server-allocated handle on the applied broadcast — that
    // identifies the originator unambiguously (handles are
    // globally unique, allocated by the server). Listen-host uses
    // `dispatch_overlay_events` to rebind via `rebind_to_handle`
    // before calling this reconciler, so the same filter holds for
    // both deployment modes.
    let bound = overlay.handle_for_request(request_id);
    if bound != Some(applied.handle) {
        return;
    }
    let op_count = applied.operations.len();
    // Build a ref-only lookup so we don't pay a clone per failure
    // unless we actually need to emit `PendingOpFailedAtApply`. Most
    // failures aren't overlay-tracked, so skipping the clone there is
    // a real saving on large batches.
    let failure_for: std::collections::HashMap<
        u32,
        &factory_protocol::mutation::OperationFailureInfo,
    > = applied
        .operation_failures
        .iter()
        .map(|(idx, info)| (*idx, info))
        .collect();

    for op_index in 0..op_count {
        let key = RequestKey {
            request_id,
            op_index: op_index as u32,
        };
        // Failure path: drop the entry (if any) and emit per-op
        // failure. Whether the entry exists or not, the failure is
        // surfaced — but per-op overlay teardown only needs to fire
        // for tracked ops.
        if let Some(&failure_ref) = failure_for.get(&(op_index as u32)) {
            if overlay.drop_entry(key).is_some() {
                outputs.push(ClientOutput::PendingOpFailedAtApply {
                    request_id,
                    op_index: op_index as u32,
                    failure: failure_ref.clone(),
                });
            }
            continue;
        }
        // Success path: try to drop the overlay entry. If nothing
        // was tracked at this index, fast-skip; the bulk of ops in a
        // typical batch aren't overlay-tracked.
        let predicted = match overlay.drop_entry(key) {
            Some(entry) => entry.predicted,
            None => continue,
        };
        let auth_slot = applied.op_results.get(op_index).cloned().flatten();
        match (predicted, auth_slot) {
            (predicted, None) => {
                // Overlay had a real prediction but the apply pipeline
                // emitted no `OpResult`. Two reachable causes: (a)
                // cache-vs-sim drift between submit and apply (cache
                // staleness during recipe / config / topology
                // transitions); (b) an apply-pipeline regression where
                // a value-emitting op kind forgot to write
                // `result.op_results[op_index]`. Distinguishing the two
                // from this side isn't possible — log a warn and drop
                // the entry. Cache resync next tick brings the
                // embedder's render set back in line.
                tracing::warn!(
                    request_id,
                    op_index,
                    ?predicted,
                    "reconcile_overlay_with_applied: predicted entry but apply emitted no OpResult; \
                     likely cache staleness or apply-helper regression — dropping silently",
                );
                let _ = predicted;
            }
            (predicted, Some(authoritative)) => {
                let pred_match = pair_matches(&predicted, &authoritative);
                if !pred_match {
                    outputs.push(ClientOutput::PendingResultMismatch {
                        request_id,
                        op_index: op_index as u32,
                        predicted,
                        authoritative,
                    });
                }
            }
        }
    }
}

/// Structural equality between an `OpPrediction` variant and the
/// authoritative `OpResult`. Cross-variant pairings (overlay tracked
/// SetSlot, authoritative is TakeSlot) are treated as mismatch —
/// that shape change shouldn't happen, but if it does we want it
/// visible.
fn pair_matches(
    predicted: &crate::overlay::OpPrediction,
    authoritative: &factory_protocol::mutation::OpResult,
) -> bool {
    use crate::overlay::OpPrediction;
    use factory_protocol::mutation::OpResult;
    match (predicted, authoritative) {
        (OpPrediction::StoragePull(p), OpResult::StoragePull(a)) => p == a,
        (OpPrediction::StorageSetSlot(p), OpResult::StorageSetSlot(a)) => p == a,
        (OpPrediction::StorageTakeSlot(p), OpResult::StorageTakeSlot(a)) => p == a,
        (OpPrediction::StorageMoveStack(p), OpResult::StorageMoveStack(a)) => p == a,
        (OpPrediction::StorageSplitStack(p), OpResult::StorageSplitStack(a)) => p == a,
        (OpPrediction::StoragePushStacks(p), OpResult::StoragePushStacks(a)) => p == a,
        (OpPrediction::FactoryBufferPush(p), OpResult::FactoryBufferPush(a)) => p == a,
        (OpPrediction::FactoryBufferPull(p), OpResult::FactoryBufferPull(a)) => p == a,
        (OpPrediction::StationSlotAddItems(p), OpResult::StationSlotAddItems(a)) => p == a,
        (OpPrediction::StationSlotRemoveItems(p), OpResult::StationSlotRemoveItems(a)) => p == a,
        // Cross-variant pairing: predicted one kind, authoritative
        // is another. Treat as mismatch so the shape change is
        // visible (this should be impossible without a bug).
        _ => false,
    }
}

/// Free-fn body of [`NetworkedClient::sync_render_caches`] operating on
/// disjoint borrows. Future MT wrappers project a sim-lock guard for
/// `&host + &mut sim_state` and a services-write guard for
/// `&mut services`, then call this directly — same body as the
/// single-threaded path.
///
/// Public because `factory-host`'s `ListenHost::sync_render_caches`
/// reaches it via the same disjoint-borrow shape. Not for general use;
/// prefer the `&mut self` methods on `NetworkedClient` / `ListenHost`.
#[doc(hidden)]
pub fn sync_render_caches_inner(
    host: &factory_core::SimHost,
    sim_state: &mut SimState,
    services: &mut ClientServices,
) {
    post_tick_sync(host.universe(), sim_state, services);
}

/// Phase 2 post-tick sync: walks every segment's bitmap-driven dirty +
/// removed signals (per-segment `apply_dirty_caches` walker) and post-tick
/// executed / satisfaction state (`sync_entities`), then runs per-world
/// APB + fluid-network-pool iterate-all sync. Called from
/// [`NetworkedClient::sync_render_caches`] (via [`sync_render_caches_inner`])
/// and `factory_host::ListenHost::sync_render_caches`.
///
/// Borrows `&Universe + &mut SimState + &mut ClientServices`. `&mut SimState`
/// is only needed for `world_sync_scratch` buffer reuse; `&Universe` suffices
/// for every read.
pub(crate) fn post_tick_sync(
    universe: &Universe,
    sim_state: &mut SimState,
    services: &mut ClientServices,
) {
    let sync_span = tracing::info_span!("sync_entities").entered();
    for segment_id in universe.segment_ids() {
        if let Some(segment_arc) = universe.segment(segment_id) {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            let tick = segment.current_tick();
            // Look up the segment's world here so `apply_dirty_caches`
            // doesn't need to probe `segment_to_world` per segment per tick
            // for tank-cache pruning.
            let world_id = universe.world_for_segment(segment_id);
            // Process bitmap-driven mutation-time deltas (dirty + removed)
            // first, then post-tick execution/satisfaction state. Both share
            // the same per-segment lock cycle.
            services.apply_dirty_caches(world_id, &segment, universe.slot_limit_registry(), tick);
            services.sync_entities(&mut segment, universe.slot_limit_registry(), tick);
        }
    }
    let tick = universe.current_tick();
    sim_state.world_sync_scratch.clear();
    sim_state
        .world_sync_scratch
        .extend(universe.worlds_iter().map(|(id, _)| id));
    for &world_id in &sim_state.world_sync_scratch {
        services.sync_active_power_buffers(universe, world_id, tick);
        services.sync_fluid_network_pools(universe, world_id, tick);
    }
    sync_span.exit();
}

/// Free-fn body of [`NetworkedClient::handle_welcome`]. Sim-only —
/// touches `sim_state` only. Public so the concurrent wrapper can
/// dispatch under the sim mutex without round-tripping through the bare
/// type.
#[doc(hidden)]
pub fn handle_welcome_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    assigned_segments: Vec<SegmentId>,
    assigned_worlds: Vec<WorldId>,
) -> Vec<ClientOutput> {
    sim_state.pending_segments = assigned_segments;
    // Mirror the assigned worlds into the local universe with placeholder
    // coords so subsequent `LoadSegment` inputs have somewhere to land. The
    // authoritative `UniverseSnapshot` overwrites the universe on receipt,
    // replacing these placeholders with real coords + state.
    for &world_id in &assigned_worlds {
        universe.ensure_world(world_id, factory_types::WorldCoords::default());
    }
    sim_state.assigned_worlds = assigned_worlds;
    sim_state.state = ClientState::LoadingSegments {
        loaded: 0,
        total: sim_state.pending_segments.len(),
    };

    info!(
        "Received welcome with {} segments across {} assigned worlds",
        sim_state.pending_segments.len(),
        sim_state.assigned_worlds.len()
    );

    if let Some(&segment_id) = sim_state.pending_segments.first() {
        vec![ClientOutput::NeedSegment { segment_id }]
    } else {
        sim_state.state = ClientState::Running;
        vec![ClientOutput::Ready]
    }
}

/// Free-fn body for [`ClientInput::ReceiveWorldSubscribed`]. Adds the
/// new world to the local universe (with placeholder coords; a
/// follow-up `ReceiveUniverseSnapshot` overwrites with real state) and
/// extends `sim_state.assigned_worlds`. Idempotent: re-subscribing to
/// a world the client already tracks is a no-op (sorted insert with
/// dedup).
///
/// On a fresh subscribe, auto-emits [`ClientOutput::RequestResync`].
/// Without it the server would start including the new world's
/// mutations in subsequent `SendTick`s while the client still has no
/// authoritative state for that world (the local `ensure_world` here
/// stamps a placeholder), and broadcasts would apply against missing
/// data. The standard `awaiting_resync` rate-limit gate suppresses
/// further `RequestResync` outputs until the snapshot lands. Closes
/// review finding D1.
#[doc(hidden)]
pub fn handle_world_subscribed_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    ack: WorldSubscribed,
) -> Vec<ClientOutput> {
    universe.ensure_world(ack.world_id, factory_types::WorldCoords::default());
    let newly_subscribed = !sim_state.assigned_worlds.contains(&ack.world_id);
    if newly_subscribed {
        sim_state.assigned_worlds.push(ack.world_id);
        sim_state.assigned_worlds.sort();
    }
    info!(
        "Client subscribed to world {:?} (request_id={:?})",
        ack.world_id, ack.request_id
    );
    if newly_subscribed && !sim_state.awaiting_resync {
        sim_state.awaiting_resync = true;
        return vec![ClientOutput::RequestResync {
            at_tick: universe.current_tick(),
            local_checksum: None,
        }];
    }
    vec![]
}

/// Free-fn body for [`ClientInput::ReceiveSubscribeRejected`]. Surfaces
/// the rejection as [`ClientOutput::WorldSubscriptionRejected`] for the
/// game layer; no local state mutation.
#[doc(hidden)]
pub fn handle_subscribe_rejected_inner(
    _sim_state: &mut SimState,
    rejection: SubscribeRejected,
) -> Vec<ClientOutput> {
    warn!(
        "Subscribe rejected for world {:?}: {:?} (request_id={:?})",
        rejection.world_id, rejection.reason, rejection.request_id
    );
    vec![ClientOutput::WorldSubscriptionRejected {
        request_id: rejection.request_id,
        world_id: rejection.world_id,
        reason: rejection.reason,
    }]
}

/// Free-fn body for [`ClientInput::ReceiveWorldUnsubscribed`]. Drops the
/// world from `sim_state.assigned_worlds`. The world stays in the local
/// universe (re-subscribing later would resync via snapshot), but no
/// further broadcasts for that world are observed.
#[doc(hidden)]
pub fn handle_world_unsubscribed_inner(
    sim_state: &mut SimState,
    ack: WorldUnsubscribed,
) -> Vec<ClientOutput> {
    sim_state.assigned_worlds.retain(|w| *w != ack.world_id);
    info!(
        "Client unsubscribed from world {:?} (request_id={:?})",
        ack.world_id, ack.request_id
    );
    vec![]
}

/// Free-fn body of [`NetworkedClient::handle_load_segment`]. Touches
/// `host` (universe insert) + `sim_state` (pending list / state).
///
/// Routes the inserted segment into the first world the welcome assigned to
/// this client. Multi-world clients should receive segment state via
/// `ReceiveUniverseSnapshot` (which carries `segment_to_world`); the
/// `LoadSegment` input is a single-world test convenience and an alternate
/// entry point for callers that bootstrap segments outside the snapshot path.
#[doc(hidden)]
pub fn handle_load_segment_inner(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
    segment_id: SegmentId,
    segment: Segment,
) -> Vec<ClientOutput> {
    let world_id = match sim_state.assigned_worlds.first().copied() {
        Some(id) => id,
        None => {
            tracing::error!(
                "LoadSegment for {:?} arrived before ReceiveWelcome populated \
                 assigned_worlds; dropping",
                segment_id
            );
            return vec![];
        }
    };
    if let Err(e) = host
        .universe_mut()
        .insert_segment(world_id, segment_id, segment)
    {
        tracing::error!("Failed to load segment {:?}: {:?}", segment_id, e);
        return vec![];
    }

    sim_state.pending_segments.retain(|&id| id != segment_id);

    if let ClientState::LoadingSegments { loaded, total } = &mut sim_state.state {
        *loaded += 1;
        info!("Loaded segment {:?} ({}/{})", segment_id, *loaded, *total);
    }

    if let Some(&next_segment) = sim_state.pending_segments.first() {
        vec![ClientOutput::NeedSegment {
            segment_id: next_segment,
        }]
    } else {
        sim_state.state = ClientState::Running;
        vec![ClientOutput::Ready]
    }
}

/// Free-fn body of [`NetworkedClient::handle_segment_mutation_scheduled`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_segment_mutation_scheduled_inner(
    sim_state: &mut SimState,
    overlay: &mut crate::overlay::OverlayService,
    pending_constructions: &mut crate::pending_constructions::PendingConstructions,
    scheduled: SegmentMutationScheduled,
) -> Vec<ClientOutput> {
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;

    // Only consume the pending-map entry if this broadcast originated
    // from _this_ client. Matching strictly against `my_client_id`
    // (when known) closes the cross-client `request_id` collision
    // window: two clients can each have pending `request_id = 0`
    // in-flight, and without the id check one client's broadcast
    // would false-positive against the other's pending map. If
    // `my_client_id` is unset (listen-host / offline), fall back to
    // "any `Client(_)` origin" — correct for single-client sessions.
    let is_ours = match (scheduled.origin, sim_state.my_client_id) {
        (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => sender == my_id,
        (factory_protocol::ScheduledMutationOrigin::Client(_), None) => true,
        (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
    } && sim_state.requests.pending.remove(&request_id).is_some();

    // Record the server-allocated handle under our local request_id
    // so `WorldMutator::cancel(request_id)` can resolve it.
    // Entries are cleaned up in the apply / rejected / cancelled
    // paths below.
    if is_ours {
        sim_state
            .requests
            .request_to_handle
            .insert(request_id, handle);
        // Mirror the rebind on the overlay: it tracks predicted ops
        // by `request_id` at submit time, then needs the handle for
        // future cancel/handle-keyed flows.
        overlay.rebind_to_handle(request_id, handle);
        // Same rebind for the pending-construction registry — its
        // entries were pushed at submit time with `handle: None` and
        // get the server-allocated handle here so cancel-by-handle
        // teardown later can find them.
        pending_constructions.rebind_to_handle(request_id, handle);
    }

    // Deduplicate by handle. Handles are unique across both
    // families and origins; request_id alone would collide across
    // multiple server-origin entries that all carry request_id=0.
    let already_queued = sim_state
        .requests
        .scheduled_mutations
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }

    if is_ours {
        vec![ClientOutput::SegmentMutationAccepted {
            request_id,
            apply_at_tick,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of [`NetworkedClient::handle_segment_mutation_rejected`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_segment_mutation_rejected_inner(
    sim_state: &mut SimState,
    overlay: &mut crate::overlay::OverlayService,
    pending_constructions: &mut crate::pending_constructions::PendingConstructions,
    rejected: SegmentMutationRejected,
) -> Vec<ClientOutput> {
    let request_id = rejected.request_id;

    // Two arrival shapes both surface as `SegmentMutationRejected`:
    //   - Schedule-time reject (segment-not-assigned, segment-missing,
    //     etc.) — the entry is still in `pending` and was never moved
    //     into `request_to_handle` (no broadcast yet).
    //   - Apply-time reject — `SegmentMutationScheduled` already moved the
    //     entry from `pending` into `request_to_handle`.
    // Drop from both maps and surface the rejection if either had it.
    // Bitwise-OR rather than `||` so neither side short-circuits:
    // both removes must run unconditionally.
    let was_ours = sim_state.requests.pending.remove(&request_id).is_some()
        | sim_state
            .requests
            .request_to_handle
            .remove(&request_id)
            .is_some();

    // Drop overlay entries unconditionally — even if the client
    // doesn't recognize the rejected request_id (impossible in
    // practice given the bookkeeping above, but cheap to be
    // defensive). The existing `SegmentMutationRejected` ClientOutput
    // covers UI signaling for the whole request; per-op overlay
    // teardown is silent here. PR4+ may want per-op signals if a
    // rejection mid-batch leaves some ops applied and some not — out
    // of scope today since the wire schedule-time reject takes the
    // whole batch.
    let _dropped = overlay.drop_request(request_id);
    // Same teardown for the pending-construction registry — embedder
    // sees the entry leave the query and stops drawing the placeholder.
    let _dropped_constructions = pending_constructions.drop_request(request_id);

    if was_ours {
        vec![ClientOutput::SegmentMutationRejected {
            request_id,
            error: rejected.error,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of [`NetworkedClient::handle_world_mutation_scheduled`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_world_mutation_scheduled_inner(
    sim_state: &mut SimState,
    scheduled: WorldMutationScheduled,
) -> Vec<ClientOutput> {
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;

    // Strict origin match — see sibling `handle_segment_mutation_scheduled_inner`
    // for rationale.
    let is_ours = match (scheduled.origin, sim_state.my_client_id) {
        (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => sender == my_id,
        (factory_protocol::ScheduledMutationOrigin::Client(_), None) => true,
        (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
    } && sim_state.requests.pending.remove(&request_id).is_some();

    if is_ours {
        sim_state
            .requests
            .request_to_handle
            .insert(request_id, handle);
    }

    let already_queued = sim_state
        .requests
        .scheduled_power_topology
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_power_topology
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }

    if is_ours {
        vec![ClientOutput::WorldMutationAccepted {
            request_id,
            apply_at_tick,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of [`NetworkedClient::handle_world_mutation_rejected`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_world_mutation_rejected_inner(
    sim_state: &mut SimState,
    rejected: WorldMutationRejected,
) -> Vec<ClientOutput> {
    let request_id = rejected.request_id;

    // See `handle_segment_mutation_rejected_inner` for the two arrival shapes
    // and why both maps must be drained.
    let was_ours = sim_state.requests.pending.remove(&request_id).is_some()
        | sim_state
            .requests
            .request_to_handle
            .remove(&request_id)
            .is_some();

    if was_ours {
        vec![ClientOutput::WorldMutationRejected {
            request_id,
            error: rejected.error,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of [`NetworkedClient::handle_cancelled`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_cancelled_inner(
    sim_state: &mut SimState,
    overlay: &mut crate::overlay::OverlayService,
    pending_constructions: &mut crate::pending_constructions::PendingConstructions,
    msg: Cancelled,
) -> Vec<ClientOutput> {
    let handle = msg.handle;
    let reason = msg.reason;

    // Drop the request_id → handle mapping so `cancel(request_id)`
    // reports `UnknownRequestId` for an entry that's terminally
    // cancelled.
    sim_state
        .requests
        .request_to_handle
        .retain(|_, h| *h != handle);
    // Drop the matching overlay entries (no-op if the cancelled
    // request had no overlay-tracked ops). Existing
    // `Cancelled` ClientOutput below conveys the cancel to
    // the UI; per-op overlay teardown is silent.
    let _dropped = overlay.drop_by_handle(handle);
    // Same teardown for the pending-construction registry — its
    // entries are keyed by handle for cancel symmetry.
    let _dropped_constructions = pending_constructions.drop_by_handle(handle);

    // Find the handle in the segment-scheduled queue and remove it.
    let mutation_tick = sim_state
        .requests
        .scheduled_mutations
        .iter()
        .find_map(|(tick, entries)| entries.iter().any(|m| m.handle == handle).then_some(*tick));
    if let Some(tick) = mutation_tick {
        let entries = sim_state
            .requests
            .scheduled_mutations
            .get_mut(&tick)
            .unwrap();
        entries.retain(|m| m.handle != handle);
        if entries.is_empty() {
            sim_state.requests.scheduled_mutations.remove(&tick);
        }
        return vec![ClientOutput::Cancelled { handle, reason }];
    }

    // Not in segment queue — scan power-topology queue.
    let power_tick = sim_state
        .requests
        .scheduled_power_topology
        .iter()
        .find_map(|(tick, entries)| entries.iter().any(|r| r.handle == handle).then_some(*tick));
    if let Some(tick) = power_tick {
        let entries = sim_state
            .requests
            .scheduled_power_topology
            .get_mut(&tick)
            .unwrap();
        entries.retain(|r| r.handle != handle);
        if entries.is_empty() {
            sim_state.requests.scheduled_power_topology.remove(&tick);
        }
        return vec![ClientOutput::Cancelled { handle, reason }];
    }

    // Never saw this handle (joined after schedule, already applied,
    // duplicate cancel, or a late-arriving `ApplyFailed` broadcast for
    // an entry the client already drained locally). For `ApplyFailed`
    // still surface the event to the game layer — the local apply
    // already ran, but the signal is useful for desync diagnostics
    // and debug breadcrumbs. For explicit cancels (ServerRequested /
    // ClientRequested) drop silently since the queue entry is gone
    // and the game layer has nothing to tear down.
    match reason {
        CancellationReason::ApplyFailed => {
            vec![ClientOutput::Cancelled { handle, reason }]
        }
        CancellationReason::ServerRequested | CancellationReason::ClientRequested => {
            tracing::debug!(
                "Received Cancelled for unknown handle {:?} (reason {:?})",
                handle,
                reason
            );
            vec![]
        }
    }
}

/// Free-fn body for the `Disconnected` arm of
/// [`NetworkedClient::process`]. Sim-only — clears every per-session
/// bookkeeping map and transitions to `Disconnected`.
#[doc(hidden)]
pub fn handle_disconnected_inner(sim_state: &mut SimState) -> Vec<ClientOutput> {
    sim_state.state = ClientState::Disconnected;
    // Clear the in-flight resync flag so that a reconnected client
    // doesn't stay stuck in "awaiting resync" from a previous session.
    sim_state.awaiting_resync = false;
    // Drop every per-session bookkeeping map: handles, ids, and
    // mappings allocated under the previous session are not valid
    // against whatever new session reconnects. Leaving them populated
    // would let `cancel(request_id)` emit a wire envelope for a
    // handle the server no longer recognises.
    sim_state.requests.pending.clear();
    sim_state.requests.request_to_handle.clear();
    sim_state.requests.handle_mappings.clear();
    sim_state.requests.handle_mapping_apply_ticks.clear();
    vec![]
}

/// Free-fn body of [`NetworkedClient::handle_world_snapshot`].
/// Destructive — replaces `host.universe()`, resets `sim_state.requests`,
/// and clears `services` to a fresh [`ClientServices`].
#[doc(hidden)]
pub fn handle_world_snapshot_inner(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
    services: &mut ClientServices,
    snapshot: UniverseSnapshot,
    pending_segment_mutations: Vec<SegmentMutationScheduled>,
    pending_world_mutations: Vec<WorldMutationScheduled>,
    handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>,
) -> Vec<ClientOutput> {
    info!(
        "Received universe snapshot at tick {} with {} segments",
        snapshot.current_tick,
        snapshot.segments.len()
    );

    // Reseed the wire-seq cursor from the server's snapshot-time
    // value before swapping the universe. Defense-1 then drops any
    // wire envelope emitted before the snapshot was taken (§7
    // post-snapshot stale-emission catch).
    sim_state.last_applied_wire_seq = snapshot.wire_seq;
    // Clear the cancelled-requests set: any cancellation predating
    // the snapshot is already applied to the rehydrated drone-network
    // state, and any post-snapshot stale event would be rejected by
    // the cursor reseed above before reaching the cancel check
    // anyway. The set rebuilds from post-snapshot `RequestCancelled`
    // wire events.
    sim_state.cancelled_requests.clear();

    // Client-mode rehydrate: the resulting universe is a mirror of
    // the server's, with the drone scheduler gated off in
    // `Universe::run` (server-authoritative).
    *host.universe_mut() = Universe::from_snapshot_client(snapshot);

    sim_state.requests.scheduled_mutations.clear();
    for mutation in pending_segment_mutations {
        sim_state
            .requests
            .scheduled_mutations
            .entry(mutation.apply_at_tick)
            .or_default()
            .push(mutation);
    }
    // Queue pending power-topology requests for future application,
    // keyed by the server's `apply_at_tick` so client + server apply
    // the same op batch at the same tick after resync.
    sim_state.requests.scheduled_power_topology.clear();
    for req in pending_world_mutations {
        sim_state
            .requests
            .scheduled_power_topology
            .entry(req.apply_at_tick)
            .or_default()
            .push(req);
    }

    // Clear in-flight requests (stale after snapshot). Both
    // `pending` (pre-broadcast) and `request_to_handle` (post-broadcast)
    // entries reference handles whose server-side state was rebuilt
    // from scratch by the snapshot, so a later `cancel(request_id)`
    // against a leftover entry would target a handle the snapshot
    // intentionally discarded.
    sim_state.requests.pending.clear();
    sim_state.requests.request_to_handle.clear();
    // Reset the cross-batch-ref mirror to exactly the handles the
    // server ships as reachable from `pending_segment_mutations` — anything
    // else is pre-snapshot and unreachable. Use the snapshot's tick
    // as the `apply_at_tick` so every restored entry sits at the
    // freshest edge of the liveness-timeout retention window (they
    // get GC'd the same way post-apply entries do, no special-casing
    // needed).
    sim_state.requests.handle_mappings.clear();
    sim_state.requests.handle_mapping_apply_ticks.clear();
    let snapshot_tick = host.universe().current_tick();
    for (handle, mappings) in handle_id_mappings {
        sim_state.requests.handle_mappings.insert(handle, mappings);
        sim_state
            .requests
            .handle_mapping_apply_ticks
            .insert(handle, snapshot_tick);
    }

    // Snapshot delivery clears any in-flight resync request: the local
    // universe is now authoritative and the next checksum comparison
    // starts from a clean slate.
    sim_state.awaiting_resync = false;

    // Clear and rebuild render caches for the new universe state.
    *services = ClientServices::new();

    // Repopulate the pending-construction registry from the
    // rehydrated `scheduled_mutations`. Filters by `origin ==
    // Client(my_client_id)` (or, when `my_client_id` is unset,
    // accepts every `Client(_)` origin — listen-host fallback,
    // mirroring the same convention as
    // `handle_segment_mutation_scheduled_inner`). Server-origin scheduled
    // mutations don't get registry entries: those represent NPC /
    // game-rule constructions, not the player's own in-flight
    // requests. The handle is bound at this point because the
    // snapshot's `pending_segment_mutations` already carry the server-
    // allocated handles, so the registry skips the `handle: None`
    // intermediate state.
    let pending_constructions = services.pending_constructions_mut();
    let mut rehydrated_constructions = 0usize;
    for entries in sim_state.requests.scheduled_mutations.values() {
        for entry in entries {
            let is_ours = match (entry.origin, sim_state.my_client_id) {
                (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => {
                    sender == my_id
                }
                (factory_protocol::ScheduledMutationOrigin::Client(_), None) => true,
                (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
            };
            if !is_ours {
                continue;
            }
            for (op_index, op) in entry.operations.iter().enumerate() {
                if let Some(spec) = crate::pending_constructions::ConstructionSpec::from_op(op) {
                    pending_constructions.push(crate::pending_constructions::PendingConstruction {
                        key: crate::overlay::RequestKey {
                            request_id: entry.request_id,
                            op_index: op_index as u32,
                        },
                        segment_id: entry.segment_id,
                        spec,
                        handle: Some(entry.handle),
                    });
                    rehydrated_constructions += 1;
                }
            }
        }
    }
    if rehydrated_constructions > 0 {
        tracing::debug!(
            rehydrated_constructions,
            "Snapshot rehydration restored pending-construction entries",
        );
    }

    sim_state.pending_segments.clear();

    sim_state.state = ClientState::Running;
    vec![ClientOutput::Ready]
}

// Compile-time Send + Sync assertions for the types the future
// concurrent-mode wrapper will hold across thread boundaries (sim
// thread + render thread). A regression that breaks `Send` / `Sync`
// fails the build before any wrapper code touches them.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NetworkedClient>();
    assert_send_sync::<SimState>();
    assert_send_sync::<ClientServices>();
};
