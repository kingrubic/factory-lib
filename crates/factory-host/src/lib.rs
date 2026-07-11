//! Listen-host deployment for factory-lib.
//!
//! A [`ListenHost`] is a single process that runs both the authoritative
//! server tick path and a local rendering client against one shared
//! `Universe`. Single-player and multiplayer flow through the same
//! server pipeline — there is no offline fast path that bypasses the
//! authoritative tick.
//!
//! Architecture:
//!
//! ```text
//! ListenHost
//! ├── client: NetworkedClient { host: SimHost, sim_state: SimState, services: ClientServices }
//! └── server: ServerSubsystem (bare — does not own Universe)
//! ```
//!
//! The `SimHost` inside `client` is the single owner of the `Universe`. The
//! `ServerSubsystem` sidecar borrows `&mut Universe` transiently through a
//! `ServerView` during [`ListenHost::tick`]. Because both
//! [`ListenHost::client_view`] and [`ListenHost::server_view`] take `&mut
//! self`, they cannot coexist — exactly one side holds `&mut Universe` at any
//! instant, enforced at compile time.
//!
//! Every successful per-segment commit produced by the server tick flips bits
//! on `Segment::cache_tracking`; `ListenHost::sync_render_caches` walks those
//! bitmaps once per tick (see [`ListenHost::tick`] step 4), so a mutation
//! submitted through the loopback (or through `server_view()` directly)
//! appears in client-side caches by the time `tick()` returns.
//!
//! # The loopback boundary
//!
//! `ListenHost::tick` takes a `Vec<LocalClientRequest>` and returns a
//! `Vec<LocalClientEvent>`. This is the boundary-shaped API: every
//! request a networked client could send the server has a
//! `LocalClientRequest` variant, and every per-tick event observable at
//! a networked client's boundary has a `LocalClientEvent` variant. The
//! listen-host is physically *one process* hosting an in-process
//! local client, registered under the reserved
//! [`factory_server::LISTEN_HOST_LOCAL_CLIENT`] handle, whose requests
//! flow through the authoritative server pipeline the same way a
//! remote client's would.
//!
//! `ClientInput` is NOT reused here: its variants (`ReceiveWelcome`,
//! `ReceiveTick`, `ReceiveSegmentMutationScheduled`,
//! `ReceiveWorldSnapshot`, `Disconnected`) are all "the server sent me
//! something", which is meaningless in a single-process loopback. A
//! `ClientInput::ReceiveTick` hypothetically routed through listen-host
//! would double-tick the universe.
//!
//! Setup-time universe construction (`add_segment`, `add_slot_limit_config`,
//! initial power/fluid topology, …) stays on [`ListenHost`] as direct
//! forwarders — those are one-shot fixture building, not gameplay, so
//! routing them through a request enum would be pointless ceremony.
//!
//! # Example
//!
//! ```ignore
//! use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
//!
//! let mut listen = ListenHost::new();
//! let segment_id = listen.add_segment(factory_types::WorldId(0), my_segment)?;
//!
//! // Submit a mutation, then pump `tick()` each frame; the apply
//! // (`SegmentMutationApplied`) arrives `min_apply_latency` ticks later
//! // (the lead-time floor, default 3) — this snippet handles one
//! // frame's events.
//! let events = listen.tick(vec![LocalClientRequest::Mutation(request)]);
//! for event in events {
//!     match event {
//!         LocalClientEvent::SegmentMutationApplied(applied) => { /* rebind pending IDs */ }
//!         LocalClientEvent::TickCompleted { tick } => { /* render */ }
//!         _ => {}
//!     }
//! }
//! ```

pub mod concurrent;

/// Re-exported error types named by `ListenHost`'s public signatures
/// (`schedule_server_*` return `Result<_, ScheduleError>`; the cancel
/// path returns `Result<_, CancelError>`), so a single-player embedder
/// can match on them without a direct `factory-server` dependency.
pub use factory_server::{CancelError, ScheduleError};

use factory_addon_types::decode_addon_frame;
use factory_client::factory_core::fluid::{FluidConnectionMutationResult, FluidNodeError};
use factory_client::factory_core::logistics::{SlotLimitConfig, StackSizeConfig};
use factory_client::factory_core::power::{
    NetworkStats, PassiveGeneratorError, PowerAttachResult, PowerConnectionMutationResult,
    PowerDetachResult, PowerDisconnectionMutationResult, PowerNodeError,
};
use factory_client::factory_core::production::{FactoryBufferInfo, FactoryBufferPort};
use factory_client::factory_core::world::mutation::{
    CommitFailures, CommitResult, SegmentMutationBatch,
};
use factory_client::factory_core::world::segment::Segment;
use factory_client::factory_core::world::{AddSegmentError, Universe};
use factory_client::{ClientView, ClientWorldMut, EntityCache, LocalBeltCache, NetworkedClient};
use factory_drone_protocol::SpatialTick;
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentMutationErrorKind, SegmentMutationRequest,
};
use factory_protocol::power_topology::{
    AppliedWorldMutation, WorldMutationErrorKind, WorldMutationRequest,
};
use factory_protocol::{CancellationReason, ScheduledMutationHandle};
use factory_server::{
    LISTEN_HOST_LOCAL_CLIENT, ServerInput, ServerOutput, ServerSubsystem, ServerView,
};
use factory_types::{
    CompactPower, FactoryId, FactoryRef, FluidNetworkRef, FluidNodeId, FluidNodeRef, FluidRate,
    FluidTankId, FluidVolume, PassiveFluidSourceId, PassiveGeneratorId, PowerBufferRef,
    PowerNetworkRef, PowerNodeRef, PoweredEntityId, SegmentId, SlotLimitConfigId, StorageRef,
    Ticks, WorldId,
};

use std::sync::{Arc, Mutex};

/// Per-tick input from the in-process local client. The listen-host
/// boundary is deliberately narrow: every request a networked client
/// could send the server maps to a variant here, and every per-tick
/// client behavior the core cares about is expressible as a sequence of
/// these. Setup-time universe construction (`add_segment`, recipe registry
/// population, initial power/fluid topology, …) stays on [`ListenHost`]
/// as direct forwarders — those are one-shot fixture building, not
/// gameplay.
///
/// `ClientInput` (which includes `ReceiveWelcome`, `ReceiveTick`,
/// `ReceiveSegmentMutationScheduled`, `ReceiveWorldSnapshot`,
/// `Disconnected`) is deliberately NOT reused here: those variants are
/// all "the server sent me something," which is meaningless in a
/// single-process loopback where the server's output feeds directly
/// back in. Reusing `ClientInput` would be an invitation to call
/// `process(ReceiveTick)` and double-tick the universe.
#[derive(Debug)]
pub enum LocalClientRequest {
    /// Request a gameplay mutation. Routed through
    /// `ServerView::process(ServerInput::ClientMutation)` — the same
    /// pipeline a networked client's `SegmentMutationRequest` would take.
    Mutation(SegmentMutationRequest),
    /// Request a world-scoped power-topology mutation. Routed through
    /// `ServerView::process(ServerInput::ClientPowerTopology)`.
    PowerTopology(WorldMutationRequest),
    /// Request a spatial-segment mutation
    /// (e.g. `SetStationDroneCount`). Routed through
    /// `ServerView::process(ServerInput::ClientAddonMutation)` — the
    /// same pipeline a networked client's
    /// `SpatialSegmentMutationRequest` takes. Acceptance fires as
    /// [`LocalClientEvent::SpatialMutationAccepted`]; apply fires as
    /// [`LocalClientEvent::SpatialMutationApplied`]; rejection fires
    /// as [`LocalClientEvent::SpatialMutationRejected`].
    SpatialMutation(factory_drone::mutation::SpatialSegmentMutationRequest),
    /// Request a **world-scoped** ghost placement
    /// (`GhostOp::PlaceGhost`). Routed through
    /// `ServerView::process(ServerInput::ClientAddonMutation)` wrapped as
    /// `SpatialAddonRequest::Ghost`, the same pipeline a networked client's
    /// `request_ghost_mutations` ships. Provided for loopback symmetry with
    /// the networked surface; the listen-host's local
    /// `pending_ghost_constructions` placeholder lifecycle is not driven
    /// (no ghost placement-lifecycle ack/apply/reject events — the only
    /// ghost-prefixed variant, the observational `LocalClientEvent::GhostBuildFailed`,
    /// is surfaced from the `SpatialTick` frame, not this placeholder registry).
    GhostMutation(factory_drone::mutation::GhostMutationRequest),
    /// Force a resync. Listen-host shares memory with the server so in
    /// practice the local and server checksums always match and this
    /// variant is exercised only by tests, but it exists so the
    /// loopback surface is complete. Routed through
    /// `ServerView::process(ServerInput::ClientRequestResync)`.
    RequestResync {
        at_tick: Ticks,
        local_checksum: Option<u64>,
    },
}

/// Per-tick event observable by the game layer running the listen-host.
/// This is the boundary analog of a networked client's `ClientOutput`,
/// trimmed to variants that make sense in a single-process deployment.
/// Wire-only events (`SendTickAck`, `SendSegmentMutationRequest`, `Ready`) are
/// omitted — the loopback satisfies those internally.
#[derive(Debug, Clone)]
pub enum LocalClientEvent {
    /// The server completed a tick. Fires once per [`ListenHost::tick`]
    /// call on the normal path.
    TickCompleted { tick: Ticks },
    /// A compiled segment reverted to interpreted execution this tick —
    /// the listen-host mirror of networked
    /// `ClientOutput::SegmentDecompiled`. Drained from the shared universe's
    /// per-segment decompile logs after the authoritative tick; **no wire**
    /// (the local core computed it). Note the *mechanism* difference from the
    /// ambient observational family below (`GhostBuildFailed` /
    /// `ConstructionDispatchAborted` / `CargoDropped`): those ride the
    /// per-client `SpatialTick` frame the authoritative encoder already built,
    /// while a decompile is a universe-resident side channel this arm drains
    /// once. All are surfaced at the listen-host boundary — the parity
    /// contract: the local client observes the same observational events a
    /// networked client does, so single-player UI feedback (a decompile's
    /// compile→revert→re-compile loop; a cargo drop; a build failure) is not
    /// lost to the deployment mode.
    SegmentDecompiled {
        segment: SegmentId,
        reason: factory_core::world::DecompileReason,
    },
    /// A segment transitioned interpreted→compiled this tick — the listen-host
    /// mirror of networked `ClientOutput::SegmentCompiled`. Drained from the
    /// shared universe's per-segment compile logs (before the decompile drain)
    /// after the authoritative tick; **no wire** (the local core computed it).
    /// `trigger` distinguishes a user compile from a deterministic
    /// sticky-recompile; a zero-lifetime sticky pair is suppressed and produces
    /// no event. Surfaced at the listen-host boundary for the same parity
    /// reason as `SegmentDecompiled` — the single-player UI observes the same
    /// compile lifecycle a networked client does.
    SegmentCompiled {
        segment: SegmentId,
        trigger: factory_core::world::CompileTrigger,
    },
    /// A construction ghost's born-config build **failed** —
    /// **observational** (parity with networked
    /// `ClientOutput::GhostBuildFailed`). The ghost is torn down by the
    /// unconditional handle-match teardown (for an `AddFailed`); this notifies
    /// the embedder so it can surface / re-place. Never a hashed effect.
    /// Drained from the local `SpatialTick` frame's `construction_events`
    /// (already delivered to the local client, previously dropped).
    GhostBuildFailed {
        ghost_id: factory_drone::GhostId,
        reason: factory_drone::GhostBuildFailureReason,
    },
    /// A construction drone's dispatch **aborted at the material pickup** —
    /// **observational** (parity with networked
    /// `ClientOutput::ConstructionDispatchAborted`). The ghost is
    /// untouched: it fell back to `Intent` and rejoins the build queue for a
    /// later re-dispatch; the drone turns around and any debited lines fly home
    /// as deposit-backs. The state changes are replicated on every peer — this
    /// only notifies the embedder. Never a hashed effect. Drained from the
    /// local `SpatialTick` frame's `construction_events`.
    ConstructionDispatchAborted {
        ghost_id: factory_drone::GhostId,
        world: WorldId,
    },
    /// In-flight drone cargo left the simulation deterministically —
    /// **observational** (parity with networked
    /// `ClientOutput::CargoDropped`). A PULL delivery bounced (the demander/home
    /// slot was retyped mid-flight), a PUSH carry-home redirect re-bounced, or a
    /// station was removed with cargo aboard; the addon drops the cargo rather
    /// than scheduling a new return flight. The drop itself is on the
    /// deterministic path (omission of re-issue on every peer); this only
    /// notifies the embedder, which decides drop-vs-disappear. Never a hashed
    /// effect. Drained from the local `SpatialTick` frame's `cargo_dropped`.
    CargoDropped {
        correlation: factory_types::RequestId,
        /// The station the drop is attributed to: the flight's owner/home for a
        /// PULL bounce or a PUSH re-bounce; the demander where the original
        /// deposit bounced when a PUSH carry-home redirect could not complete;
        /// the removed owner/home for a station-removal drop.
        station: factory_types::SlotBankRef,
        item: factory_types::ItemType,
        qty: u16,
    },
    /// The server accepted a previously-submitted
    /// [`LocalClientRequest::Mutation`] and scheduled it for
    /// `apply_at_tick`. Matches networked `ClientOutput::SegmentMutationAccepted`.
    /// Carries the server-allocated `handle` so the embedded client's
    /// overlay can bind it on accept (closes the listen-host
    /// cancel-before-apply gap that the prior thinner shape opened).
    SegmentMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
        handle: ScheduledMutationHandle,
    },
    /// The server rejected a previously-submitted
    /// [`LocalClientRequest::Mutation`].
    SegmentMutationRejected {
        request_id: u64,
        error: SegmentMutationErrorKind,
    },
    /// The server applied a mutation at this tick. Carries the full
    /// [`AppliedSegmentMutation`] (request id + id mappings + item loss), so
    /// callers can rebind pending-ID references without spelunking
    /// through the client cache.
    SegmentMutationApplied(Box<AppliedSegmentMutation>),
    /// The server accepted a previously-submitted
    /// [`LocalClientRequest::PowerTopology`] and scheduled it for
    /// `apply_at_tick`. Mirrors `SegmentMutationAccepted` for the power-topology
    /// wire family. Carries the server-allocated `handle` for symmetry
    /// (the overlay does not currently track power-topology ops, but
    /// future-proofing the surface keeps the two `*Accepted` shapes
    /// aligned).
    WorldMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
        handle: ScheduledMutationHandle,
    },
    /// The server rejected a previously-submitted
    /// [`LocalClientRequest::PowerTopology`].
    WorldMutationRejected {
        request_id: u64,
        error: WorldMutationErrorKind,
    },
    /// The server applied a power-topology request at this tick.
    WorldMutationApplied(Box<AppliedWorldMutation>),
    /// The server accepted a previously-
    /// submitted [`LocalClientRequest::SpatialMutation`] and scheduled
    /// it for `apply_at_tick`. Mirrors
    /// [`Self::SegmentMutationAccepted`] for the spatial wire family.
    SpatialMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
        handle: ScheduledMutationHandle,
    },
    /// The server rejected a previously-
    /// submitted [`LocalClientRequest::SpatialMutation`]. Mirrors
    /// [`Self::SegmentMutationRejected`] for the spatial wire family.
    SpatialMutationRejected {
        request_id: u64,
        error: factory_drone::mutation::SpatialMutationRejectionReason,
    },
    /// The server applied a spatial-segment
    /// mutation at this tick. Carries the full
    /// [`factory_drone::mutation::AppliedSpatialSegmentMutation`]
    /// (request_id + handle + segment_id + operations + per-op
    /// failures). Mirrors [`Self::SegmentMutationApplied`] for the
    /// spatial wire family.
    SpatialMutationApplied(Box<factory_drone::mutation::AppliedSpatialSegmentMutation>),
    /// A scheduled mutation or power-topology request (either submitted
    /// by the local client or injected server-origin) was cancelled
    /// before its `apply_at_tick`. Fires on every client — originators
    /// tear down any locally-shown ghost; non-originators roll back any
    /// pre-apply animation.
    Cancelled {
        handle: ScheduledMutationHandle,
        reason: CancellationReason,
    },
    /// A render-overlay-tracked op's predicted result didn't match
    /// the authoritative `OpResult` from `AppliedSegmentMutation.op_results`.
    /// Mirrors networked `ClientOutput::PendingResultMismatch`. UI
    /// should rebase optimistic display.
    PendingResultMismatch {
        request_id: u64,
        op_index: u32,
        predicted: factory_client::overlay::OpPrediction,
        authoritative: factory_protocol::mutation::OpResult,
    },
    /// A render-overlay-tracked op had a corresponding entry in
    /// `AppliedSegmentMutation.operation_failures`. Mirrors networked
    /// `ClientOutput::PendingOpFailedAtApply`.
    PendingOpFailedAtApply {
        request_id: u64,
        op_index: u32,
        failure: factory_protocol::mutation::OperationFailureInfo,
    },
}

/// Top-level container for listen-host deployment: one process that runs both
/// the authoritative server and a local client against a single shared
/// `Universe`.
///
/// See the crate-level docs for the architecture, borrow-checker guarantees,
/// and the rationale for explicit forwarders (instead of `Deref`).
pub struct ListenHost {
    /// Owns the `SimHost` and the client sidecar.
    client: NetworkedClient,
    /// Bare server sidecar — does NOT own a `Universe`. Borrows `&mut Universe`
    /// transiently through a `ServerView` during `tick()`.
    server: ServerSubsystem,
}

impl ListenHost {
    /// Constructs a new `ListenHost` with the
    /// [`DEFAULT_MIN_APPLY_LATENCY`](factory_server::DEFAULT_MIN_APPLY_LATENCY)
    /// floor — the lead-time floor for the default
    /// `drone_pipeline_delay`, the minimum that lets a scheduled
    /// reconfiguration install its drone-drain lock before applying.
    ///
    /// The server schedules mutations at `current + effective_floor()` and
    /// applies them inside `execute_tick` when the queue key equals
    /// `current + 1`, so a mutation submitted at tick N takes effect
    /// `min_apply_latency` ticks later. Single-player's synchronous-mutation
    /// feel is restored at the render layer by the deferred eager-visual-apply
    /// overlay, not by a sub-floor latency — the authoritative
    /// sim keeps the safe lead time. Use
    /// [`with_min_apply_latency`](Self::with_min_apply_latency) for an
    /// explicit (floor-satisfying) latency.
    pub fn new() -> Self {
        Self::with_min_apply_latency(factory_server::DEFAULT_MIN_APPLY_LATENCY)
    }

    /// Constructs a new `ListenHost` with an explicit minimum
    /// apply-latency floor. Forces every scheduled mutation (segment,
    /// power-topology, universe) to apply at least `min_apply_latency`
    /// ticks after submission. Construction-only — no runtime setter;
    /// rationale on
    /// [`factory_server::DedicatedServer::with_min_apply_latency`].
    /// Panics on `0` or below the lead-time floor for the embedded
    /// spatial's `drone_pipeline_delay` (see
    /// [`factory_server::assert_mutation_lead_time_floor`]).
    pub fn with_min_apply_latency(min_apply_latency: Ticks) -> Self {
        let mut client = NetworkedClient::new_standalone();
        factory_server::assert_mutation_lead_time_floor(
            min_apply_latency,
            client.spatial().drone_pipeline_delay(),
        );
        let mut server = ServerSubsystem::new_bare_with_min_apply_latency(min_apply_latency);
        // Register the in-process local client. The handle is a reserved
        // const (`u64::MAX`) so it cannot collide with sequential test
        // handles. Empty segment list at construction; `add_segment` /
        // `insert_segment` mirror the assignment as segments are added.
        server.register_listen_host_local_client(client.universe().current_tick());
        // Listen-host sessions always have exactly one local client;
        // setting its id up front lets the client's broadcast-handler
        // strictly match origin when a `SegmentMutationScheduled` echoes back
        // (see `NetworkedClient::set_client_id`).
        client.set_client_id(factory_protocol::ClientId(LISTEN_HOST_LOCAL_CLIENT.0));
        // Subscribe the local client to every world the standalone
        // constructor auto-allocated (today: only `WorldId(0)`). Boots
        // the per-world subscription set so segment-add via the
        // per-world broadcast filter picks the local client up. Worlds added
        // *after* construction still flow through `add_segment` /
        // `insert_segment`, which extend the subscription via
        // `append_client_world`. Loopback observers (the local client)
        // are also wildcard-included by the filter helpers as a
        // belt-and-suspenders, so this subscribe is for protocol
        // hygiene rather than load-bearing for filtering.
        let mut listen = Self { client, server };
        let initial_worlds: Vec<WorldId> = listen.client.universe().worlds().collect();
        for world_id in initial_worlds {
            let _ = listen
                .server_view()
                .process(ServerInput::ClientSubscribeWorld {
                    client: LISTEN_HOST_LOCAL_CLIENT,
                    request: factory_protocol::SubscribeWorld {
                        request_id: factory_types::ClientRequestId(0),
                        world_id,
                    },
                });
        }
        listen
    }

    // -----------------------------------------------------------------------
    // Component accessors (for callers that need to reach through to the
    // underlying sidecars or the shared Universe).
    // -----------------------------------------------------------------------

    /// Returns a reference to the embedded [`NetworkedClient`].
    pub fn client(&self) -> &NetworkedClient {
        &self.client
    }

    /// Returns a mutable reference to the embedded [`NetworkedClient`].
    pub fn client_mut(&mut self) -> &mut NetworkedClient {
        &mut self.client
    }

    /// Returns a mutable world facade for `world_id`, panicking if the world
    /// doesn't exist. Used by the host's flat forwarders, where the caller
    /// just received the id from a successful `add_world` — a missing id at
    /// that point is a caller bug.
    fn world_mut_unchecked(&mut self, world_id: WorldId) -> ClientWorldMut<'_> {
        self.client
            .world_mut(world_id)
            .expect("ListenHost::world_mut_unchecked: world id not present")
    }

    /// Returns the core [`factory_core::world::WorldMut`] for `world_id`.
    ///
    /// The `_unchecked` suffix here is a pair of convenience guarantees, not
    /// a skipped-invariants warning:
    ///
    /// 1. **Panics on missing world** (rather than returning `Option`) — all
    ///    callers already hold a `world_id` that came out of
    ///    `self.client.host_mut().universe_mut()`, so a missing world would
    ///    be a programmer error, not a runtime condition.
    /// 2. **Bypasses `ClientWorldMut`'s render-cache sync.** Power
    ///    mutations that require cache sync must pair this with
    ///    [`NetworkedClient::sync_factory_caches_after_mutation`] (or the
    ///    APB siblings) — see the power forwarders below.
    ///
    /// This method is private precisely so external callers can't reach
    /// for it as a faster-than-`world_mut` shortcut and forget the cache
    /// sync. Prefer [`ClientWorldMut`] outside the forwarders.
    fn core_world_mut_unchecked(&mut self, world_id: WorldId) -> factory_core::world::WorldMut<'_> {
        self.client
            .host_mut()
            .universe_mut()
            .world_mut(world_id)
            .expect("ListenHost::core_world_mut_unchecked: world id not present")
    }

    /// Returns a reference to the bare server sidecar.
    pub fn server(&self) -> &ServerSubsystem {
        &self.server
    }

    /// Returns a mutable reference to the bare server sidecar.
    pub fn server_mut(&mut self) -> &mut ServerSubsystem {
        &mut self.server
    }

    /// The out-of-band dimensional-storage pool — the **authoritative**
    /// subsystem the shared-memory loop runs. A listen-host has no replicated
    /// `DimensionalPoolMirror`: server and client share one universe, so the
    /// embedder reads pool balances/caps (and registers endpoints / runs player
    /// intents via [`Self::dimensional_mut`]) straight off the authority. This
    /// is the local-client analog of a networked client's `dimensional()`
    /// mirror — same `balance` / `cap` read surface.
    ///
    /// **Read pool aggregates here, not via `client().dimensional()`:** the
    /// embedded local client's own `DimensionalPoolMirror` is **never fed** (the
    /// advisory broadcast is boundary-invisible in shared memory) and stays
    /// empty.
    pub fn dimensional(&self) -> &factory_dimensional_storage::DimensionalStorage {
        self.server.dimensional()
    }

    /// Mutable view of the authoritative dimensional-storage pool — the
    /// embedder registers endpoints, sets caps, and runs player deposit/withdraw
    /// intents through this. See [`Self::dimensional`].
    pub fn dimensional_mut(&mut self) -> &mut factory_dimensional_storage::DimensionalStorage {
        self.server.dimensional_mut()
    }

    // Note: `min_apply_latency` is construction-only — set via
    // `with_min_apply_latency`. No runtime setter; see the field-level
    // doc on `ServerSubsystem::effective_floor` for rationale.

    /// Returns a reference to the underlying `Universe`.
    pub fn universe(&self) -> &Universe {
        self.client.universe()
    }

    /// Returns a reference to the paired spatial/drone driver.
    /// Delegates to the owned
    /// `NetworkedClient` (the shared single-process universe is
    /// server-authoritative — `SpatialSim::new()` runs the scheduler).
    ///
    /// **Renderers should prefer [`Self::render_view`].** Drawing drone
    /// flights through the render projection reads the services caches only;
    /// this raw accessor is the escape hatch for non-render uses (tests,
    /// tooling, mutation-side passthroughs).
    pub fn spatial(&self) -> &factory_drone::SpatialSim {
        self.client.spatial()
    }

    /// Mutable view of the paired spatial/drone driver.
    ///
    /// **Restoring spatial state through this raw accessor is
    /// off-contract.** The embedded `SpatialSim` runs the scheduler
    /// (`SpatialSim::new()`), so the lead-time floor applies; a
    /// raw `apply_spatial_snapshot` / `apply_spatial_universe_context`
    /// here can drift `drone_pipeline_delay` above what this host's
    /// `min_apply_latency` was floored against without re-checking the
    /// floor (it surfaces only at the next [`server_view`](Self::server_view)).
    /// Use [`Self::restore_spatial_snapshot`] /
    /// [`Self::restore_spatial_universe_context`], which re-assert the
    /// floor atomically *before* swapping state.
    pub fn spatial_mut(&mut self) -> &mut factory_drone::SpatialSim {
        self.client.spatial_mut()
    }

    /// Restores the embedded spatial driver from a
    /// [`SpatialSnapshot`](factory_drone::SpatialSnapshot), re-asserting
    /// the lead-time floor against the snapshot's *effective*
    /// (clamped) `drone_pipeline_delay` **before** swapping state. The
    /// host-level sibling of
    /// [`factory_server::DedicatedServer::restore_spatial_snapshot`]; see
    /// there for the contract.
    ///
    /// # Panics
    /// If the restored (clamped) `drone_pipeline_delay` would violate the
    /// floor for this host's `min_apply_latency`.
    pub fn restore_spatial_snapshot(&mut self, snapshot: factory_drone::SpatialSnapshot) {
        factory_server::assert_mutation_lead_time_floor(
            self.server.effective_floor(),
            factory_drone::policy::clamp_drone_pipeline_delay(snapshot.drone_pipeline_delay),
        );
        self.client.spatial_mut().apply_spatial_snapshot(snapshot);
    }

    /// Restores the drone/spatial universe-tier half from a
    /// [`SpatialUniverseContext`](factory_drone::SpatialUniverseContext),
    /// re-asserting the lead-time floor against the context's
    /// *effective* (clamped) `drone_pipeline_delay` **before** swapping
    /// state. The universe-context sibling of
    /// [`Self::restore_spatial_snapshot`].
    ///
    /// # Panics
    /// If the restored (clamped) `drone_pipeline_delay` would violate the
    /// floor for this host's `min_apply_latency`.
    pub fn restore_spatial_universe_context(
        &mut self,
        context: factory_drone::SpatialUniverseContext,
    ) {
        factory_server::assert_mutation_lead_time_floor(
            self.server.effective_floor(),
            factory_drone::policy::clamp_drone_pipeline_delay(context.drone_pipeline_delay),
        );
        self.client
            .spatial_mut()
            .apply_spatial_universe_context(context);
    }

    /// Disjoint `(&Universe, &mut SpatialSim)` split (the standard
    /// disjoint-field-borrow accessor).
    pub fn universe_and_spatial_mut(&mut self) -> (&Universe, &mut factory_drone::SpatialSim) {
        self.client.universe_and_spatial_mut()
    }

    /// Iterates all world IDs in insertion order.
    pub fn worlds(&self) -> impl Iterator<Item = WorldId> + '_ {
        self.client.universe().worlds()
    }

    /// Returns a transient `ClientView` bundling `&mut Universe` with the client
    /// sidecar. Cannot coexist with [`server_view`](Self::server_view) because
    /// both take `&mut self`.
    pub fn client_view(&mut self) -> ClientView<'_> {
        self.client.view_mut()
    }

    /// Phase 3 (render reads): returns a `&self`-flavoured view over the
    /// render caches. Forwards to [`NetworkedClient::render_view`].
    pub fn render_view(&self) -> factory_client::RenderView<'_> {
        self.client.render_view()
    }

    /// Returns a transient `ServerView` bundling `&mut Universe` with the server
    /// sidecar. Cannot coexist with [`client_view`](Self::client_view) because
    /// both take `&mut self`.
    pub fn server_view(&mut self) -> ServerView<'_> {
        // `ServerView` also bundles the
        // paired `&mut SpatialSim`. The `Universe` and the `SpatialSim`
        // both live in `self.client`, so a single `client.host_mut()`
        // + `&mut self.client.spatial` would be a double mutable
        // borrow. `client.split_mut()` yields disjoint `&mut` borrows
        // of all four client pieces; `&mut self.server` borrows the
        // distinct `server` field (the established disjoint-field
        // pattern, same shape as `Self::split_mut`).
        let (host, _sim_state, _services, spatial) = self.client.split_mut();
        ServerView::new(host.universe_mut(), &mut self.server, spatial)
    }

    // -----------------------------------------------------------------------
    // Server-origin scheduling
    //
    // Upper-layer game rules running in-process can inject scheduled
    // mutations with a caller-chosen delay without routing through the
    // loopback's `LocalClientRequest::Mutation` path. These are
    // server-origin (no client originator); the returned
    // `ScheduledMutationHandle` is the caller's handle on the queued
    // entry for cancel.
    //
    // The returned events are what the local client sees from the
    // primitive's broadcast — for server-origin schedules this is empty
    // (see the translator: server-origin `BroadcastSegmentMutationScheduled`
    // emits no `SegmentMutationAccepted`), so the caller typically ignores it.
    // For cancel, the translator emits `LocalClientEvent::Cancelled`
    // which the game layer can use for animation teardown.
    // -----------------------------------------------------------------------

    /// Injects a server-origin scheduled mutation. Forwards to
    /// [`ServerSubsystem::schedule_server_mutation`] and routes the
    /// resulting broadcast through the listen-host translator so the
    /// in-process event stream mirrors what a networked client would see.
    pub fn schedule_server_mutation(
        &mut self,
        world_id: WorldId,
        segment: SegmentId,
        ops: Vec<factory_protocol::mutation::SegmentOp>,
        delay: Ticks,
    ) -> Result<
        (
            factory_protocol::ScheduledMutationHandle,
            Vec<LocalClientEvent>,
        ),
        ScheduleError,
    > {
        // Disjoint (&Universe, &mut SpatialSim) split so the schedule
        // path can install supplier reconfiguration locks alongside the server.
        let (universe, spatial) = self.client.universe_and_spatial_mut();
        let (handle, outputs) = self
            .server
            .schedule_server_mutation(universe, spatial, world_id, segment, ops, delay)?;
        Ok((handle, translate_server_outputs(outputs)))
    }

    /// Injects a server-origin scheduled power-topology request. Forwards
    /// to [`ServerSubsystem::schedule_server_power_topology`].
    pub fn schedule_server_power_topology(
        &mut self,
        world_id: WorldId,
        ops: Vec<factory_protocol::power_topology::PowerTopologyOp>,
        delay: Ticks,
    ) -> Result<
        (
            factory_protocol::ScheduledMutationHandle,
            Vec<LocalClientEvent>,
        ),
        ScheduleError,
    > {
        let universe = self.client.universe();
        let (handle, outputs) = self
            .server
            .schedule_server_power_topology(universe, world_id, ops, delay)?;
        Ok((handle, translate_server_outputs(outputs)))
    }

    /// Injects a server-origin scheduled universe-tier mutation
    /// ([`UniverseOp`] — research caps, slot-limit / stack-size config ops,
    /// world removal). Forwards to
    /// [`ServerSubsystem::schedule_server_universe_mutation`] and routes the
    /// resulting broadcast through the listen-host translator so the
    /// in-process event stream mirrors what a networked client would see.
    ///
    /// This is the single-player embedder path to fire config ops
    /// through the same lockstep pipeline as networked mode —
    /// mid-session config changes MUST ride this (not the direct
    /// `set_slot_limit_config` / `set_stack_size_config` setters) or the
    /// local client's registry diverges from the authoritative server.
    ///
    /// The same applies to mid-session **topology** growth:
    /// `UniverseOp::{AddWorld, AddWorldSegment}` ride this forwarder rather
    /// than the direct `Universe::add_world` / `ListenHost::add_segment`
    /// boot APIs. Both minted ids are **read-after-apply** — query the
    /// universe *after* `apply_at_tick` (an `AddWorld`'s `WorldId` /
    /// `AddWorldSegment`'s `SegmentId` are never echoed on the wire). The
    /// forwarder does **not** auto-subscribe the local client to a new
    /// `AddWorld` world — parity with dedicated-server semantics (clients
    /// drive subscription). A listen-host embedder that wants the new world
    /// locally-owned subscribes exactly like a networked client would, after
    /// the add applies.
    ///
    /// [`UniverseOp`]: factory_protocol::mutation::UniverseOp
    pub fn schedule_server_universe_mutation(
        &mut self,
        op: factory_protocol::mutation::UniverseOp,
        delay: Ticks,
    ) -> Result<
        (
            factory_protocol::ScheduledMutationHandle,
            Vec<LocalClientEvent>,
        ),
        ScheduleError,
    > {
        let universe = self.client.universe();
        let (handle, outputs) = self
            .server
            .schedule_server_universe_mutation(universe, op, delay)?;
        Ok((handle, translate_server_outputs(outputs)))
    }

    /// Injects a server-origin scheduled spatial-tier **universe-scoped**
    /// mutation ([`SpatialUniverseOp`] — the drone-network / transport-cost
    /// registry lifecycle). Forwards to
    /// [`ServerSubsystem::schedule_server_spatial_universe_mutation`] and routes
    /// the resulting broadcast through the listen-host translator (which
    /// **swallows** it: the shared sim already scheduled + will apply the op, so
    /// re-applying a wire copy would double-apply — the same rationale as the
    /// universe-tier swallow).
    ///
    /// This is the single-player embedder path to fire drone-network / registry
    /// ops through the same lockstep pipeline as networked mode; mid-session
    /// these MUST ride this forwarder (not the direct `SpatialSim` mutators —
    /// `add_drone_network`, `add_transport_cost_config`, etc.) or a networked
    /// client of the listen-host diverges. Minted ids (`AddTransportCostConfig`,
    /// `AddDroneNetwork`) are **read-after-apply** — query [`Self::spatial`]
    /// after `apply_at_tick`.
    ///
    /// [`SpatialUniverseOp`]: factory_drone::mutation::SpatialUniverseOp
    pub fn schedule_server_spatial_universe_mutation(
        &mut self,
        op: factory_drone::mutation::SpatialUniverseOp,
        delay: Ticks,
    ) -> Result<
        (
            factory_protocol::ScheduledMutationHandle,
            Vec<LocalClientEvent>,
        ),
        ScheduleError,
    > {
        let universe = self.client.universe();
        let spatial = self.client.spatial();
        let (handle, outputs) = self
            .server
            .schedule_server_spatial_universe_mutation(universe, spatial, op, delay)?;
        Ok((handle, translate_server_outputs(outputs)))
    }

    /// Injects a server-origin scheduled spatial-tier **segment-scoped**
    /// mutation ([`SpatialSegmentOp`] — station drone-count / power-source
    /// config). Forwards to
    /// [`ServerSubsystem::schedule_server_spatial_segment_mutation`] and routes
    /// the resulting broadcast through the listen-host translator. The
    /// translator emits **no** `SpatialMutationAccepted` local event for a
    /// server-origin schedule (there is no originating client to ack — the
    /// shared sim applies the op server-side), so the returned event stream is
    /// empty at schedule time.
    ///
    /// This is the single-player embedder path to fire station config through
    /// the same lockstep pipeline as networked mode; mid-session these MUST
    /// ride this forwarder (not the direct `SpatialSim` mutators —
    /// `apply_station_drone_count_change`, `apply_station_power_source_change`)
    /// or a networked client of the listen-host diverges from the authoritative
    /// server. The returned [`ScheduledMutationHandle`] is cancellable
    /// pre-apply via [`Self::cancel_scheduled`].
    ///
    /// [`SpatialSegmentOp`]: factory_drone::mutation::SpatialSegmentOp
    /// [`ScheduledMutationHandle`]: factory_protocol::ScheduledMutationHandle
    pub fn schedule_server_spatial_segment_mutation(
        &mut self,
        segment: SegmentId,
        ops: Vec<factory_drone::mutation::SpatialSegmentOp>,
        delay: Ticks,
    ) -> Result<
        (
            factory_protocol::ScheduledMutationHandle,
            Vec<LocalClientEvent>,
        ),
        ScheduleError,
    > {
        let universe = self.client.universe();
        let (handle, outputs) = self
            .server
            .schedule_server_spatial_segment_mutation(universe, segment, ops, delay)?;
        Ok((handle, translate_server_outputs(outputs)))
    }

    /// Cancels a scheduled mutation or power-topology request by handle.
    /// Forwards to [`ServerSubsystem::cancel_scheduled`] with
    /// `CancellationReason::ServerRequested`. Returns translated events
    /// for the local client (a single `LocalClientEvent::Cancelled`
    /// on success; empty on `NotFound`).
    pub fn cancel_scheduled(
        &mut self,
        handle: factory_protocol::ScheduledMutationHandle,
    ) -> Result<Vec<LocalClientEvent>, CancelError> {
        let (universe, spatial) = self.client.universe_and_spatial_mut();
        let outputs = self.server.cancel_scheduled(
            universe,
            spatial,
            handle,
            CancellationReason::ServerRequested,
        )?;
        Ok(translate_server_outputs(outputs))
    }

    // -----------------------------------------------------------------------
    // Tick
    // -----------------------------------------------------------------------

    /// Advances the simulation by one tick via the loopback: forwards any
    /// local-client requests as `ServerInput` events, runs the authoritative
    /// server tick, routes every resulting commit through the client
    /// cache layer, and translates the server's per-client outputs back
    /// into [`LocalClientEvent`]s addressed to the in-process local
    /// client.
    ///
    /// Sequence:
    /// 1. **Stamp liveness.** The in-process local client always counts
    ///    as current, so we stamp `acked_tick = universe.current_tick()`
    ///    before the tick runs. No other clients are touched — if a
    ///    real remote peer were registered, its liveness signal must
    ///    come from genuine `ClientTickAck` inputs.
    /// 2. **Forward local requests as `ServerInput`s.** Each
    ///    `LocalClientRequest` maps 1:1 onto a `ServerInput` variant
    ///    under the `LISTEN_HOST_LOCAL_CLIENT` handle. Outputs from
    ///    `process()` (e.g. `BroadcastSegmentMutationScheduled`,
    ///    `RejectMutation`, the `SendUniverseContext` + per-world
    ///    `SendWorldSnapshot` + `ResyncComplete` stream for resync
    ///    requests) are collected into the same buffer as the tick outputs.
    /// 3. **Run the server tick** via `ServerView::force_tick` —
    ///    render-cache sync is bitmap-driven (each commit sets bits in
    ///    `segment.sync_dirty_*` / `sync_removed_*`, which Phase 2 reads).
    /// 4. **Sync render caches** via [`Self::sync_render_caches`], which
    ///    walks segment dirty + removed bitmaps, post-tick executed /
    ///    satisfaction state, and runs iterate-all sync for APBs + fluid
    ///    network pools. No local `CompositionDriver::run` — the server already
    ///    ran it in step 3.
    /// 5. **Translate server outputs** addressed to the local client
    ///    into `LocalClientEvent`s and return them.
    ///
    /// Returns a flat `Vec<LocalClientEvent>`. `TickCompleted` fires
    /// exactly once per tick; `SegmentMutationAccepted` / `SegmentMutationRejected` /
    /// `SegmentMutationApplied` fire as produced by the server during this
    /// tick. `SendUniverseContext` / `SendWorldSnapshot` / `ResyncComplete`
    /// responses (from resync requests) are intentionally swallowed:
    /// listen-host shares memory with the server, so the snapshot would
    /// be identical to the in-memory universe. Tests that need to observe
    /// resync flow should use [`server_view`](Self::server_view) directly.
    pub fn tick(&mut self, inputs: Vec<LocalClientRequest>) -> Vec<LocalClientEvent> {
        let mut outputs = self.tick_sim(inputs);
        // Phase 1.5: overlay symmetry. The bare `tick_sim_inner` runs
        // the in-process server and translates server outputs to
        // `LocalClientEvent`s but does NOT re-enter the embedded
        // client's `handle_mutation_*` lifecycle, so the overlay
        // (which lives on `ClientServices`) never sees apply / reject
        // / cancel transitions. Dispatch them here so listen-host
        // overlay state stays in sync with networked overlay state.
        // Same code path drives both: networked uses
        // `factory_client::reconcile_overlay_with_applied` from
        // `handle_tick_post_sync_phase_inner`; listen-host calls it
        // here.
        let registries = self.client.services_mut().split_overlay_and_pending_mut();
        dispatch_overlay_events(registries, &mut outputs);
        self.sync_render_caches();
        outputs
    }

    /// Phase 1 (sim advance): run the authoritative server tick over the
    /// shared `Universe` and translate the produced server outputs into
    /// [`LocalClientEvent`]s. Does **not** touch [`factory_client::ClientServices`]
    /// — call [`Self::sync_render_caches`] afterwards to push the
    /// segment-level dirty bitmap state into the render caches.
    pub fn tick_sim(&mut self, inputs: Vec<LocalClientRequest>) -> Vec<LocalClientEvent> {
        // The authoritative tick needs
        // `&mut Universe` AND the paired `&mut SpatialSim`, both owned
        // by `self.client`. `split_mut` yields disjoint `&mut` borrows
        // of all four client pieces, so `host` + `spatial` can be
        // handed to `tick_sim_inner` together (the listen-host's
        // `SpatialSim` is the client's — server-mode via
        // `NetworkedClient::new_standalone`, scheduler runs,
        // server-authoritative).
        let (host, _sim_state, _services, spatial) = self.client.split_mut();
        tick_sim_inner(host, &mut self.server, spatial, inputs)
    }

    /// Phase 2: walk segment dirty/removed bitmaps + post-tick executed
    /// state and sync the render caches. Borrows `&Universe + &mut
    /// SimState + &mut ClientServices` — disjoint from Phase 1's
    /// `&mut Universe + &mut SimState + &mut ServerSubsystem`.
    pub fn sync_render_caches(&mut self) {
        // Render-cache sync joins the
        // paired `SpatialSim` for station `coordinates` / `network_id`.
        let (host, sim_state, services, spatial) = self.client.split_mut();
        factory_client::sync_render_caches_inner(host, sim_state, services, spatial);
    }

    /// Returns disjoint `&mut` borrows of the four top-level pieces. Used by
    /// callers that need to drive Phase 1 / Phase 2 themselves (e.g. future
    /// MT model wrappers) instead of going through [`Self::tick`].
    pub fn split_mut(
        &mut self,
    ) -> (
        &mut factory_core::SimHost,
        &mut ServerSubsystem,
        &mut factory_client::SimState,
        &mut factory_client::ClientServices,
        &mut factory_drone::SpatialSim,
    ) {
        let (host, sim_state, services, spatial) = self.client.split_mut();
        (host, &mut self.server, sim_state, services, spatial)
    }

    /// Decomposes into the four owned sub-pieces. Used by the
    /// concurrent wrapper's `from_inner` to project them into separate
    /// locks. Pair with [`Self::from_parts`].
    #[doc(hidden)]
    pub fn into_parts(
        self,
    ) -> (
        factory_core::SimHost,
        ServerSubsystem,
        factory_client::SimState,
        factory_client::ClientServices,
        factory_drone::SpatialSim,
    ) {
        let (host, sim_state, services, spatial) = self.client.into_parts();
        (host, self.server, sim_state, services, spatial)
    }

    /// Reverse of [`Self::into_parts`]. Used by the concurrent wrapper's
    /// `into_inner` to reassemble after dropping the locks.
    #[doc(hidden)]
    pub fn from_parts(
        host: factory_core::SimHost,
        server: ServerSubsystem,
        sim_state: factory_client::SimState,
        services: factory_client::ClientServices,
        spatial: factory_drone::SpatialSim,
    ) -> Self {
        Self {
            client: NetworkedClient::from_parts(host, sim_state, services, spatial),
            server,
        }
    }

    // -----------------------------------------------------------------------
    // Forwarders to NetworkedClient
    //
    // These are explicit per-method forwarders (not Deref). Each one is a
    // direct client-side path — appropriate for reads, render-cache setup,
    // and one-shot universe setup. For per-tick gameplay mutations use
    // `server_view().process(ServerInput::ClientMutation { ... })` instead,
    // which routes through the authoritative server pipeline.
    // -----------------------------------------------------------------------

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.client.current_tick()
    }

    /// Returns a reference to the client services (render caches).
    pub fn services(&self) -> &factory_client::ClientServices {
        self.client.services()
    }

    /// Returns a mutable reference to the client services (render caches).
    pub fn services_mut(&mut self) -> &mut factory_client::ClientServices {
        self.client.services_mut()
    }

    /// Returns the render cache for a segment's belts.
    pub fn belt_cache_mut(&mut self, segment: SegmentId) -> Option<&mut LocalBeltCache> {
        self.client.services_mut().belt_cache_mut(segment)
    }

    /// Returns the factory cache for a segment.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, factory_client::FactoryCacheEntry>> {
        self.client.services().factory_cache(segment)
    }

    // --- Direct universe-setup mutators -----------------------------------------
    //
    // These forward straight to `NetworkedClient`, which mutates the shared
    // `Universe` directly. They are the right path for test and one-shot
    // setup (the segment/network doesn't exist yet, so there's no client
    // ownership to gate gameplay mutations on). Gameplay mutations should
    // go through `server_view().process(ClientMutation { ... })` instead.
    //
    // **Boot/setup only**: these mutate the shared universe
    // in-process, which is fine at boot (before the pipeline models a
    // networked peer). They are NOT the mid-session topology path — the
    // direct `Universe::add_world` and these `add_segment`/`insert_segment`
    // mutators bypass the op stream that announces topology to clients, so a
    // dedicated-server embedder using the analogous direct APIs mid-session
    // would silently desync. Mid-session topology growth rides
    // `UniverseOp::{AddWorld, AddWorldSegment}` through
    // [`Self::schedule_server_universe_mutation`] (in shared memory the
    // listen host applies through the server's shared body; the local client
    // stays in lockstep for free).

    /// Adds a segment to the specified world with an auto-generated id.
    /// Idempotently subscribes the in-process local client to `world_id`
    /// so that `LocalClientRequest::Mutation` submissions targeting any
    /// segment in this world pass the server's ownership check.
    ///
    /// Boot/setup convenience — see the module-section note above: mid-session
    /// topology growth rides `UniverseOp::AddWorldSegment` via
    /// [`Self::schedule_server_universe_mutation`], not this direct mutator.
    pub fn add_segment(
        &mut self,
        world_id: WorldId,
        segment: Segment,
    ) -> Result<SegmentId, AddSegmentError> {
        // `ClientWorldMut` does
        // core-insert + client-cache reg but can't reach `SpatialSim`,
        // so the owner restores the lockstep here by seeding the
        // paired `SpatialSim.segment_spatial` with the registered id.
        // It must be the post-registration id: the pre-`set_id`
        // construction id is the `(0, 0)` placeholder for any
        // `Segment::new()` / `SegmentBuilder` caller, and seeding with
        // it would let multiple segments emit colliding `RequestId`s.
        let id = self.world_mut_unchecked(world_id).add_segment(segment)?;
        self.client.spatial_mut().seed_segment_spatial(id);
        self.server
            .append_client_world(LISTEN_HOST_LOCAL_CLIENT, world_id);
        Ok(id)
    }

    /// Inserts a segment with a caller-chosen id into the specified world.
    /// Idempotently subscribes the local client to `world_id` (see
    /// [`add_segment`](Self::add_segment)).
    ///
    /// Boot/setup convenience — see the module-section note above: mid-session
    /// topology growth rides `UniverseOp::AddWorldSegment` (auto-mint) via
    /// [`Self::schedule_server_universe_mutation`], not this explicit-id
    /// direct mutator.
    pub fn insert_segment(
        &mut self,
        world_id: WorldId,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        // See `add_segment` — pair the
        // SpatialSim seed in lockstep with the core insert, using the
        // registered `id`.
        self.world_mut_unchecked(world_id)
            .insert_segment(id, segment)?;
        self.client.spatial_mut().seed_segment_spatial(id);
        self.server
            .append_client_world(LISTEN_HOST_LOCAL_CLIENT, world_id);
        Ok(())
    }

    /// Removes a segment from the shared universe. Clears render caches
    /// for the segment. The local client's `assigned_worlds` is not
    /// touched — world subscription outlives individual segments.
    ///
    /// Returns `true` if the segment existed and was removed, `false` if
    /// it did not exist.
    pub fn remove_segment(&mut self, segment_id: SegmentId) -> bool {
        let Some(world_id) = self.client.universe().world_for_segment(segment_id) else {
            return false;
        };
        let removed = self
            .world_mut_unchecked(world_id)
            .remove_segment(segment_id);
        if removed {
            // Drop the paired
            // `SegmentSpatialState` in lockstep with the core remove.
            self.client.spatial_mut().drop_segment_spatial(segment_id);
        }
        removed
    }

    /// Applies an owned [`SegmentMutationBatch`] to a segment by
    /// inferring its world. Direct client-side path; see the module
    /// docs — prefer `server_view().process(ClientMutation { .. })`
    /// for gameplay mutations.
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch(
        &mut self,
        segment_id: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        let world_id = self.client.universe().world_for_segment(segment_id)?;
        self.world_mut_unchecked(world_id)
            .commit_segment_batch(segment_id, batch)
    }

    /// Returns an Arc handle to a segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.client.universe().segment(id)
    }

    /// Registers a new slot-limit config.
    ///
    /// **Boot-fixture API.** Safe before the loopback client is live; a
    /// mid-session add MUST instead ride
    /// [`Self::schedule_server_universe_mutation`] with
    /// `UniverseOp::AddSlotLimitConfig` or the registry diverges from the
    /// authoritative server.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.client.add_slot_limit_config(config)
    }

    /// Replaces the slot-limit config at `id`. Returns `true` if the ID was
    /// valid.
    ///
    /// **Boot-fixture API.** Safe before the loopback client is live; a
    /// mid-session change MUST instead ride
    /// [`Self::schedule_server_universe_mutation`] with
    /// `UniverseOp::SetSlotLimitConfig` (raise-only in v1) or the local
    /// registry diverges from the authoritative server.
    pub fn set_slot_limit_config(
        &mut self,
        id: SlotLimitConfigId,
        config: SlotLimitConfig,
    ) -> bool {
        self.client.set_slot_limit_config(id, config)
    }

    /// Replaces the universe-wide output stack-size config.
    ///
    /// **Boot-fixture API.** Safe before the loopback client is live; a
    /// mid-session change MUST instead ride
    /// [`Self::schedule_server_universe_mutation`] with
    /// `UniverseOp::SetStackSizeConfig` or the local config diverges from the
    /// authoritative server.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.client.set_stack_size_config(config)
    }

    // --- Power -------------------------------------------------------------

    /// Creates a new (empty) power node in the specified world.
    pub fn add_power_node(&mut self, world: WorldId) -> PowerNodeRef {
        let local = self.core_world_mut_unchecked(world).add_power_node();
        PowerNodeRef::new(world, local)
    }

    /// Creates a new passive generator in the specified world.
    pub fn add_passive_generator(
        &mut self,
        world: WorldId,
        output_per_tick: CompactPower,
    ) -> PassiveGeneratorId {
        self.core_world_mut_unchecked(world)
            .add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator, returning its previous output.
    pub fn remove_passive_generator(
        &mut self,
        world: WorldId,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.core_world_mut_unchecked(world)
            .remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.core_world_mut_unchecked(node.world)
            .attach_passive_generator(id, node)
    }

    /// Attaches a powered entity to a node.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeRef,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        let world = node.world;
        let result = self
            .core_world_mut_unchecked(world)
            .attach_to_power_node(entity, node)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.client
            .sync_factory_caches_after_mutation(world, &[factory_ref]);
        Ok(result)
    }

    /// Detaches a powered entity from its power node.
    pub fn detach_from_power(
        &mut self,
        world: WorldId,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        let result = self
            .core_world_mut_unchecked(world)
            .detach_from_power(entity)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.client
            .sync_factory_caches_after_mutation(world, &[factory_ref]);
        Ok(result)
    }

    /// Attaches a segment-resident consumer-agnostic power buffer (a combat
    /// battery, a drone-station/depot trip-energy foot) to a power node,
    /// forwarding to the existing
    /// [`WorldMut::attach_power_buffer`](factory_core::world::WorldMut::attach_power_buffer)
    /// (routed via `node.world`, mirroring [`Self::attach_to_power_node`]).
    /// The `claimed_generation` gates the attach against the buffer's live
    /// sidecar; stamp it from the add's `CommitResult` mint or
    /// [`Universe::power_buffer_generation`].
    ///
    /// **Setup-time fixture lane only** (the direct-config-mutator pattern):
    /// safe before the loopback client is live, for one-shot placement. A
    /// **mid-session** attach MUST instead ride
    /// [`Self::schedule_server_power_topology`] with
    /// `PowerTopologyOp::AttachPowerBuffer`, or networked clients of this
    /// listen host diverge from the authoritative server.
    ///
    /// No render-cache sync call is issued (unlike
    /// [`Self::attach_to_power_node`]): `PowerBufferCacheEntry` is
    /// sync-every-tick (an attached buffer charges every tick, with no
    /// execution bitmap), so the next tick's `sync_power_buffers` observes
    /// the new attachment on its own.
    pub fn attach_power_buffer(
        &mut self,
        buffer: PowerBufferRef,
        claimed_generation: u16,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.core_world_mut_unchecked(node.world)
            .attach_power_buffer(buffer, claimed_generation, node)
    }

    /// Detaches a segment-resident consumer-agnostic power buffer from its
    /// node, forwarding to the existing
    /// [`WorldMut::detach_power_buffer`](factory_core::world::WorldMut::detach_power_buffer)
    /// (explicit `world` param, mirroring [`Self::detach_from_power`]). The
    /// `claimed_generation` gates the detach against the buffer's live
    /// sidecar.
    ///
    /// **Setup-time fixture lane only** (the direct-config-mutator pattern):
    /// safe before the loopback client is live. A **mid-session** detach MUST
    /// instead ride [`Self::schedule_server_power_topology`] with
    /// `PowerTopologyOp::DetachPowerBuffer`, or networked clients of this
    /// listen host diverge from the authoritative server.
    ///
    /// No render-cache sync call is issued: a detached buffer reads
    /// `network == NONE` (fill rate 0), which the next tick's
    /// `sync_power_buffers` observes on its own.
    pub fn detach_power_buffer(
        &mut self,
        world: WorldId,
        buffer: PowerBufferRef,
        claimed_generation: u16,
    ) -> Result<(), PowerNodeError> {
        self.core_world_mut_unchecked(world)
            .detach_power_buffer(buffer, claimed_generation)
    }

    /// Connects two power nodes into the same network.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let world = a.world;
        let result = self
            .core_world_mut_unchecked(world)
            .connect_power_nodes(a, b)?;
        self.client
            .sync_factory_caches_after_mutation(world, &result.affected_factories);
        Ok(result)
    }

    /// Disconnects two power nodes.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let world = a.world;
        let result = self
            .core_world_mut_unchecked(world)
            .disconnect_power_nodes(a, b)?;
        self.client
            .sync_factory_caches_after_mutation(world, &result.affected_factories);
        Ok(result)
    }

    /// Returns the current satisfaction ratio for a power network.
    pub fn power_satisfaction(&self, network: PowerNetworkRef) -> u64 {
        self.client
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0)
    }

    /// Returns network stats for the network containing `node`.
    pub fn power_node_stats(&self, node: PowerNodeRef) -> Option<NetworkStats> {
        self.client.world(node.world)?.power_node_stats(node)
    }

    /// Returns the network ref a power node is part of.
    pub fn network_for_node(&self, node: PowerNodeRef) -> Option<PowerNetworkRef> {
        self.client.world(node.world)?.network_for_node(node)
    }

    // --- Fluids ------------------------------------------------------------

    /// Creates a new fluid node in a segment.
    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world).add_fluid_node(segment_id)
    }

    /// Connects two fluid nodes.
    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(a.segment)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world).connect_fluid_nodes(a, b)
    }

    /// Adds a tank to a fluid node.
    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(node.segment)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world).add_tank(node, capacity)
    }

    /// Creates a new passive fluid source.
    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world)
            .add_passive_fluid_source(segment_id, rate)
    }

    /// Attaches a passive fluid source to a node.
    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world)
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    /// Connects a factory fluid input to a junction.
    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(factory.segment)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world)
            .connect_fluid_input(factory, input_index, junction)
    }

    /// Connects a factory fluid output to a junction.
    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let world = self
            .client
            .universe()
            .world_for_segment(factory.segment)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        self.world_mut_unchecked(world)
            .connect_fluid_output(factory, output_index, junction)
    }

    // --- Storage & factory buffer reads ------------------------------------

    /// Returns the number of alive storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        let world = self.client.universe().world_for_segment(segment)?;
        self.client.world(world)?.storage_count(segment)
    }

    /// Returns the total item count in a storage.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        let world = self.client.universe().world_for_segment(storage.segment)?;
        self.client.world(world)?.storage_item_count(storage)
    }

    /// Returns connection buffer info for a factory.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        let world = self.client.universe().world_for_segment(factory.segment)?;
        self.client.world(world)?.factory_buffer_info(factory)
    }

    /// Returns (input_count, output_count) for a factory's buffers.
    pub fn factory_buffer_port_count(&self, factory: FactoryRef) -> Option<(usize, usize)> {
        let world = self.client.universe().world_for_segment(factory.segment)?;
        self.client.world(world)?.factory_buffer_port_count(factory)
    }

    /// Returns info about a single slot of a factory's connection buffer.
    pub fn factory_buffer_slot_info(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
    ) -> Option<factory_client::BufferSlotInfo> {
        let world = self.client.universe().world_for_segment(factory.segment)?;
        self.client
            .world(world)?
            .factory_buffer_slot_info(factory, port)
    }

    /// Returns full stats for a power network.
    pub fn network_stats(&self, network: PowerNetworkRef) -> Option<NetworkStats> {
        self.client.world(network.world)?.network_stats(network)
    }
}

/// Free-fn body of [`ListenHost::tick_sim`] operating on disjoint
/// borrows of the bare sub-pieces (sim host + server). Lets future MT
/// wrappers acquire one lock guard for the sim slot (host + sim_state +
/// server) and call into the same implementation the single-threaded
/// path uses — no borrow-shape drift between modes.
pub(crate) fn tick_sim_inner(
    host: &mut factory_core::SimHost,
    server: &mut ServerSubsystem,
    spatial: &mut factory_drone::SpatialSim,
    inputs: Vec<LocalClientRequest>,
) -> Vec<LocalClientEvent> {
    // Step 1: stamp liveness for the local client so the liveness
    // timeout never fires on the in-process participant.
    let current = host.universe().current_tick();
    server.ack_client_for_listen_host(LISTEN_HOST_LOCAL_CLIENT, current);

    // Step 2: forward local requests as ServerInputs under the local
    // client handle.
    let mut server_out: Vec<ServerOutput> = Vec::new();
    for input in inputs {
        let input_outputs = match input {
            LocalClientRequest::Mutation(request) => {
                ServerView::new(host.universe_mut(), server, spatial).process(
                    ServerInput::ClientMutation {
                        client: LISTEN_HOST_LOCAL_CLIENT,
                        request,
                    },
                )
            }
            LocalClientRequest::PowerTopology(request) => {
                ServerView::new(host.universe_mut(), server, spatial).process(
                    ServerInput::ClientPowerTopology {
                        client: LISTEN_HOST_LOCAL_CLIENT,
                        request,
                    },
                )
            }
            LocalClientRequest::SpatialMutation(request) => {
                // Encode the typed request into the generic inbound addon
                // frame (tag 0 = spatial) — the same shape a
                // networked client's `SendAddonMutationRequest` ships.
                ServerView::new(host.universe_mut(), server, spatial).process(
                    ServerInput::ClientAddonMutation {
                        client: LISTEN_HOST_LOCAL_CLIENT,
                        tag: factory_drone::SPATIAL_ADDON_TAG,
                        payload: factory_addon_types::encode_addon_frame(
                            &factory_drone::mutation::SpatialAddonRequest::Segment(request),
                        ),
                    },
                )
            }
            LocalClientRequest::GhostMutation(request) => {
                // Same tag-0 addon-frame ingress as the spatial
                // family, wrapped in the `Ghost` discriminant.
                ServerView::new(host.universe_mut(), server, spatial).process(
                    ServerInput::ClientAddonMutation {
                        client: LISTEN_HOST_LOCAL_CLIENT,
                        tag: factory_drone::SPATIAL_ADDON_TAG,
                        payload: factory_addon_types::encode_addon_frame(
                            &factory_drone::mutation::SpatialAddonRequest::Ghost(request),
                        ),
                    },
                )
            }
            LocalClientRequest::RequestResync {
                at_tick,
                local_checksum,
            } => ServerView::new(host.universe_mut(), server, spatial).process(
                ServerInput::ClientRequestResync {
                    client: LISTEN_HOST_LOCAL_CLIENT,
                    at_tick,
                    local_checksum,
                    // Listen-host resyncs always short-circuit
                    // server-side; the world_subset value is moot,
                    // pass full resync for symmetry with the
                    // dedicated-server default.
                    world_subset: None,
                },
            ),
        };
        server_out.extend(input_outputs);
    }

    // Step 3: run the authoritative tick. Cache sync is bitmap-driven;
    // the server outputs translated below carry every wire-protocol
    // artifact (id_mappings, item loss, etc.) the local client needs.
    {
        let mut view = ServerView::new(host.universe_mut(), server, spatial);
        let tick_outputs = view.force_tick();
        server_out.extend(tick_outputs);
    }

    let mut events = translate_server_outputs(server_out);

    // Listen-host decompile arm: drain the shared universe's
    // per-segment decompile logs into `LocalClientEvent::SegmentDecompiled`
    // via the centralized `Universe` drain. The listen host runs the
    // authoritative tick over ONE shared universe (client == server,
    // co-located), so this is the ONLY decompile drain site — the networked
    // client-mirror `tick_sim_inner` is NOT reached here. Both this tick's
    // mutation-time reasons (the coarse hook, fired during the `ClientMutation`
    // processing + scheduled apply above) and its run-time reasons
    // (`run_compiled` inside `force_tick`) have landed in the logs by now. No
    // wire: `force_tick` computed them locally.
    // Compile drain FIRST — the decompile drain below self-cleans the shared
    // `compiled_segments` index the compile drain reads, so draining compiles
    // after would strand the compile event of a segment that compiled and
    // decompiled the same tick.
    for (segment_id, trigger) in host.universe_mut().drain_segment_compile_events() {
        events.push(LocalClientEvent::SegmentCompiled {
            segment: segment_id,
            trigger,
        });
    }
    for (segment_id, reason) in host.universe_mut().drain_segment_decompile_events() {
        events.push(LocalClientEvent::SegmentDecompiled {
            segment: segment_id,
            reason,
        });
    }
    events
}

/// Translates `ServerOutput`s produced during `ListenHost::tick` into
/// the `LocalClientEvent` surface exposed to listen-host callers.
///
/// Exhaustive match: every `ServerOutput` variant has a deliberate
/// decision here. If a new variant is added to `ServerOutput` upstream,
/// the compiler forces an explicit call about whether it's observable
/// at the local-client boundary.
fn translate_server_outputs(outputs: Vec<ServerOutput>) -> Vec<LocalClientEvent> {
    let mut events = Vec::with_capacity(outputs.len());
    for out in outputs {
        match out {
            ServerOutput::SendTick {
                client,
                tick,
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums: _,
            } if client == LISTEN_HOST_LOCAL_CLIENT => {
                events.push(LocalClientEvent::TickCompleted { tick });
                for applied in segment_mutations_applied.iter() {
                    events.push(LocalClientEvent::SegmentMutationApplied(Box::new(
                        applied.clone(),
                    )));
                }
                for applied in world_mutations_applied.iter() {
                    events.push(LocalClientEvent::WorldMutationApplied(Box::new(
                        applied.clone(),
                    )));
                }
            }
            ServerOutput::BroadcastSegmentMutationScheduled {
                recipients,
                scheduled,
            } => {
                // Server-origin mutations have no client originator — the
                // upper layer called `schedule_server_mutation` and already
                // has the handle. Emitting a `SegmentMutationAccepted` event
                // (whose semantics is "your submission was accepted")
                // would be misleading. The listen-host's local client only
                // observes broadcasts whose recipient list includes it.
                if recipients.contains(&LISTEN_HOST_LOCAL_CLIENT)
                    && matches!(
                        scheduled.origin,
                        factory_protocol::ScheduledMutationOrigin::Client(_)
                    )
                {
                    events.push(LocalClientEvent::SegmentMutationAccepted {
                        request_id: scheduled.request_id,
                        apply_at_tick: scheduled.apply_at_tick,
                        handle: scheduled.handle,
                    });
                }
            }
            ServerOutput::BroadcastWorldMutationScheduled {
                recipients,
                scheduled,
            } => {
                if recipients.contains(&LISTEN_HOST_LOCAL_CLIENT)
                    && matches!(
                        scheduled.origin,
                        factory_protocol::ScheduledMutationOrigin::Client(_)
                    )
                {
                    events.push(LocalClientEvent::WorldMutationAccepted {
                        request_id: scheduled.request_id,
                        apply_at_tick: scheduled.apply_at_tick,
                        handle: scheduled.handle,
                    });
                }
            }
            ServerOutput::BroadcastAddonScheduled {
                recipients,
                tag,
                payload,
            } if tag == factory_drone::SPATIAL_ADDON_TAG => {
                // Decode the discriminated tag-0 WRAPPER, never a bare
                // family struct: rkyv roots archived values at the buffer
                // tail, so a bare-struct decode can "succeed" against a
                // size-identical sibling variant's payload (a 0-op Ghost
                // frame validates as a garbage Segment ack). The exhaustive
                // match also forces a new family arm to decide its
                // local-ack story here at compile time.
                match decode_addon_frame::<factory_drone::mutation::SpatialAddonScheduled>(
                    &payload,
                ) {
                    Ok(factory_drone::mutation::SpatialAddonScheduled::Segment(scheduled)) => {
                        if recipients.contains(&LISTEN_HOST_LOCAL_CLIENT)
                            && matches!(
                                scheduled.origin,
                                factory_protocol::ScheduledMutationOrigin::Client(_)
                            )
                        {
                            events.push(LocalClientEvent::SpatialMutationAccepted {
                                request_id: scheduled.request_id,
                                apply_at_tick: scheduled.apply_at_tick,
                                handle: scheduled.handle,
                            });
                        }
                    }
                    // No listen-host ghost-accepted event exists (the
                    // networked `ClientOutput::GhostMutationAccepted` has no
                    // `LocalClientEvent` sibling); the schedule already took
                    // effect in shared memory.
                    Ok(factory_drone::mutation::SpatialAddonScheduled::Ghost(_)) => {}
                    // Server-origin spatial-universe op: no
                    // local-client submitter to ack + no separate wire mirror to
                    // apply against (shared sim). Schedule + apply have already
                    // taken effect in shared memory — the broadcast is swallowed,
                    // the same posture as `BroadcastUniverseMutationScheduled`.
                    Ok(factory_drone::mutation::SpatialAddonScheduled::Universe(_)) => {}
                    Err(e) => {
                        // In-process frame encoded by this same binary — a
                        // decode failure is a programmer error, not wire skew
                        // (no local event to surface; remote clients get the
                        // raw ServerOutput stream, not this translation).
                        debug_assert!(
                            false,
                            "undecodable spatial addon scheduled frame: {e}"
                        );
                    }
                }
            }
            ServerOutput::BroadcastCancelled {
                recipients,
                cancelled,
            } => {
                if recipients.contains(&LISTEN_HOST_LOCAL_CLIENT) {
                    events.push(LocalClientEvent::Cancelled {
                        handle: cancelled.handle,
                        reason: cancelled.reason,
                    });
                }
            }
            ServerOutput::RejectMutation { client, rejection }
                if client == LISTEN_HOST_LOCAL_CLIENT =>
            {
                events.push(LocalClientEvent::SegmentMutationRejected {
                    request_id: rejection.request_id,
                    error: rejection.error,
                });
            }
            ServerOutput::RejectAddonMutation {
                client,
                tag,
                payload,
            } if client == LISTEN_HOST_LOCAL_CLIENT
                && tag == factory_drone::SPATIAL_ADDON_TAG =>
            {
                // Decode the generic addon reject frame to the
                // typed spatial schedule-time rejection.
                if let Ok(rejection) = decode_addon_frame::<
                    factory_drone::mutation::SpatialSegmentMutationRejected,
                >(&payload)
                {
                    events.push(LocalClientEvent::SpatialMutationRejected {
                        request_id: rejection.request_id,
                        error: rejection.error,
                    });
                }
            }
            ServerOutput::RejectPowerTopology { client, rejection }
                if client == LISTEN_HOST_LOCAL_CLIENT =>
            {
                events.push(LocalClientEvent::WorldMutationRejected {
                    request_id: rejection.request_id,
                    error: rejection.error,
                });
            }
            // The in-process local client should never be disconnected:
            // the loopback stamps liveness every tick. If this fires,
            // there is a bug in the liveness/resync bookkeeping.
            ServerOutput::DisconnectClient { client, reason } => {
                debug_assert_ne!(
                    client, LISTEN_HOST_LOCAL_CLIENT,
                    "listen-host local client disconnected by its own server: {reason}"
                );
            }
            // Boundary-invisible: listen-host shares memory with the
            // server, so the welcome / snapshot / universe-context /
            // per-server TickCompleted signals have no analog on the local
            // client side. `SendUniverseContext` in particular would be a
            // destructive replace if applied via the wire path (its
            // REPLACE semantics overwrite world coords and clear drone
            // networks before re-installing) — the shared universe is
            // already correct, so silence is mandatory, not optional.
            // Non-local-client `SendTick` / `RejectMutation` are outputs
            // addressed to other registered clients (e.g. synthetic test
            // handles) and are not observable at the local client boundary.
            // Surface the spatial tick frame's
            // `spatial_segment_mutations_applied` for the local client
            // (mirrors the `SendTick.segment_mutations_applied` drain
            // above). The shared-memory rationale that keeps
            // `drone_outputs` boundary-invisible doesn't apply to
            // `spatial_segment_mutations_applied`: the per-op failure
            // info is server-authoritative output that the embedder
            // needs to reconcile against its own
            // `LocalClientRequest::SpatialMutation` submissions (same
            // contract as `SegmentMutationApplied`). The generic
            // `SendAddonTick` frame is decoded back to the typed
            // `SpatialTick` here.
            //
            // The same frame also carries the **ambient observational**
            // family (parity): `construction_events`
            // (`GhostBuildFailed` / `DispatchAborted`) and `cargo_dropped`.
            // The authoritative tick staged and `encode_per_client_tick_frames`
            // drained these exactly once for every registered client
            // (including the local one), so this is a pure surface — no new
            // staging, no discard discipline (contrast the universe-resident
            // decompile side channel, drained separately). Walk in frame order
            // (deterministically built by the encoder). Non-observational
            // `ConstructionEvent` kinds (`GhostPlaced` / `GhostDispatched` /
            // `GhostCommitting`) drive networked mirror state the shared
            // universe already holds — boundary-invisible here.
            ServerOutput::SendAddonTick {
                client,
                tag,
                payload,
            } if client == LISTEN_HOST_LOCAL_CLIENT
                && tag == factory_drone::SPATIAL_ADDON_TAG =>
            {
                if let Ok(spatial) = decode_addon_frame::<SpatialTick>(&payload) {
                    for applied in spatial.spatial_segment_mutations_applied.iter() {
                        events.push(LocalClientEvent::SpatialMutationApplied(Box::new(
                            applied.clone(),
                        )));
                    }
                    for event in spatial.construction_events.iter() {
                        match event {
                            factory_drone::ConstructionEvent::GhostBuildFailed {
                                ghost_id,
                                reason,
                                ..
                            } => {
                                events.push(LocalClientEvent::GhostBuildFailed {
                                    ghost_id: *ghost_id,
                                    reason: *reason,
                                });
                            }
                            factory_drone::ConstructionEvent::DispatchAborted {
                                ghost_id,
                                world,
                                ..
                            } => {
                                events.push(LocalClientEvent::ConstructionDispatchAborted {
                                    ghost_id: *ghost_id,
                                    world: *world,
                                });
                            }
                            factory_drone::ConstructionEvent::GhostPlaced { .. }
                            | factory_drone::ConstructionEvent::GhostDispatched { .. }
                            | factory_drone::ConstructionEvent::GhostCommitting { .. } => {}
                        }
                    }
                    for drop in spatial.cargo_dropped.iter() {
                        events.push(LocalClientEvent::CargoDropped {
                            correlation: drop.correlation,
                            station: drop.station,
                            item: drop.item,
                            qty: drop.qty,
                        });
                    }
                }
            }
            ServerOutput::SendTick { .. }
            | ServerOutput::SendWelcome { .. }
            | ServerOutput::SendUniverseContext { .. }
            // The addon-tier paired
            // envelopes are boundary-invisible for the same reason
            // `SendUniverseContext` is a no-op here — the
            // listen-host runs server + client against ONE shared
            // `Universe`, so the scheduler already populated the shared
            // drone state; re-applying the wire copy would double-apply
            // (drone outputs) or destructively REPLACE (context /
            // bundle). Silence is mandatory, not optional. The
            // exhaustive match forces this explicit decision.
            //
            // Note: the `SendAddonTick` arm
            // above splits off the `spatial_segment_mutations_applied`
            // surface for the local client. The remaining `SendAddonTick`
            // pattern below catches NON-local-client recipients
            // (synthetic test handles) and any non-spatial addon tag.
            | ServerOutput::SendAddonTick { .. }
            | ServerOutput::SendAddonUniverseCtx { .. }
            | ServerOutput::SendAddonWorldSnapshot { .. }
            // Per-world snapshot + resync terminator are
            // wire-only payloads. Same rationale as
            // `SendUniverseContext` — the shared universe is already
            // correct, so the listen-host's local client never gets a
            // resync stream (its `ClientRequestResync` short-circuits
            // server-side before this code runs).
            | ServerOutput::SendWorldSnapshot { .. }
            | ServerOutput::ResyncComplete { .. }
            | ServerOutput::RejectMutation { .. }
            | ServerOutput::RejectPowerTopology { .. }
            // Non-local-client / non-spatial-tag `RejectAddonMutation`
            // (the local spatial reject is handled by the guarded arm
            // above).
            | ServerOutput::RejectAddonMutation { .. }
            | ServerOutput::TickCompleted { .. }
            | ServerOutput::SendWorldSubscribed { .. }
            | ServerOutput::SendSubscribeRejected { .. }
            | ServerOutput::SendWorldUnsubscribed { .. }
            // Universe-tier mutations are server-origin only —
            // the local-client side has no submitter to ack and no separate
            // wire mirror to apply against (shared universe). Schedule and
            // apply have already taken effect in shared memory by the time
            // these broadcasts surface.
            | ServerOutput::BroadcastUniverseMutationScheduled { .. }
            | ServerOutput::BroadcastAppliedUniverseMutation { .. }
            // Non-spatial-tag addon schedule broadcast (the local spatial
            // ack is handled by the guarded arm above; no other addon is
            // registered at N=1).
            | ServerOutput::BroadcastAddonScheduled { .. }
            // The advisory dimensional-pool broadcast / snapshot are
            // boundary-invisible: the listen-host's local client reads the
            // *authoritative* pool directly (`ListenHost::dimensional()`), so
            // there is no mirror to feed and no client-side event. (Remote
            // clients of a listen-host receive these via the raw `ServerOutput`
            // stream the embedder forwards, not this local-client translation.)
            | ServerOutput::BroadcastDimensional { .. }
            | ServerOutput::SendDimensional { .. } => {}
        }
    }
    events
}

/// Run overlay reconciliation against the listen-host's translated
/// `LocalClientEvent`s. Mutates `events` in-place to append any
/// overlay-derived signals (`PendingResultMismatch`,
/// `PendingOpFailedAtApply`) that fall out of comparing predictions
/// against authoritative `op_results`.
///
/// Lifecycle binding: `LocalClientEvent::SegmentMutationAccepted` carries the
/// server-allocated `handle`, so the overlay and pending-construction
/// registries are bound at accept time — the same shape as networked
/// `handle_segment_mutation_scheduled_inner`. Cancel-by-handle on listen-host
/// works for cancel-before-apply requests because the binding happens
/// at accept, not at apply.
///
/// The dispatch logic mirrors networked
/// [`factory_client::handle_tick_post_sync_phase_inner`] +
/// [`factory_client::handle_segment_mutation_scheduled_inner`] +
/// [`factory_client::handle_segment_mutation_rejected_inner`] +
/// [`factory_client::handle_cancelled_inner`] — same
/// reconciliation, fed by the trimmed `LocalClientEvent` shape
/// instead of the wire types.
///
/// Public so test harnesses can drive it manually; production callers
/// see it via [`ListenHost::tick`] / [`crate::concurrent::ConcurrentListenHost::tick`].
pub fn dispatch_overlay_events(
    registries: &mut factory_client::OverlayRegistries,
    events: &mut Vec<LocalClientEvent>,
) {
    use factory_client::ClientOutput;
    let factory_client::OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        // The listen-host ghost-placeholder lifecycle is not driven here
        // (no ghost placement-lifecycle events — the observational
        // `GhostBuildFailed` is surfaced from the `SpatialTick` frame, not
        // this placeholder registry). Bound ignored so the destructure stays
        // exhaustive.
        pending_ghost_constructions: _,
    } = registries;

    // Walk a snapshot of the current event count; any overlay-derived
    // events we push are appended after this index and excluded from
    // the iteration so they don't recursively re-enter the dispatcher.
    let original_len = events.len();
    let mut overlay_outputs: Vec<ClientOutput> = Vec::new();
    for event in events.iter().take(original_len) {
        match event {
            LocalClientEvent::SegmentMutationAccepted {
                request_id, handle, ..
            } => {
                // Bind handle at accept time so cancel-before-apply
                // and apply-time reconciliation both find it. Mirrors
                // networked `handle_segment_mutation_scheduled_inner`.
                overlay.rebind_to_handle(*request_id, *handle);
                pending_constructions.rebind_to_handle(*request_id, *handle);
                pending_removals.rebind_to_handle(*request_id, *handle);
            }
            LocalClientEvent::SegmentMutationApplied(applied) => {
                factory_client::reconcile_overlay_with_applied(
                    overlay,
                    applied,
                    &mut overlay_outputs,
                );
                // Pending-construction registry: drop the entries
                // belonging to this batch — the construction lifecycle
                // is over for every op (success or per-op failure). Drop
                // by the server-allocated handle, not `request_id`: the
                // listen-host's in-process client shares the wire
                // `request_id` space with any remote clients, so a
                // colliding cross-client apply would otherwise prematurely
                // drop a still-in-flight ghost. The handle is bound at
                // accept time (`SegmentMutationAccepted` → rebind).
                let _dropped = pending_constructions.drop_by_handle(applied.handle);
                let _dropped_removals = pending_removals.drop_by_handle(applied.handle);
            }
            LocalClientEvent::SegmentMutationRejected { request_id, .. } => {
                let _dropped = overlay.drop_request(*request_id);
                let _dropped_constructions = pending_constructions.drop_request(*request_id);
                let _dropped_removals = pending_removals.drop_request(*request_id);
            }
            LocalClientEvent::Cancelled { handle, .. } => {
                let _dropped = overlay.drop_by_handle(*handle);
                let _dropped_constructions = pending_constructions.drop_by_handle(*handle);
                let _dropped_removals = pending_removals.drop_by_handle(*handle);
            }
            // WorldMutationAccepted carries a handle for symmetry, but
            // overlay doesn't track power-topology ops today, so no
            // rebind. Other events don't touch overlay state.
            _ => {}
        }
    }

    // Translate the ClientOutputs the reconciler emits into the
    // listen-host's LocalClientEvent shape. Only overlay-related
    // outputs are produced by the reconciler, so this match is
    // exhaustive over what we'd see.
    for out in overlay_outputs {
        match out {
            ClientOutput::PendingResultMismatch {
                request_id,
                op_index,
                predicted,
                authoritative,
            } => {
                events.push(LocalClientEvent::PendingResultMismatch {
                    request_id,
                    op_index,
                    predicted,
                    authoritative,
                });
            }
            ClientOutput::PendingOpFailedAtApply {
                request_id,
                op_index,
                failure,
            } => {
                events.push(LocalClientEvent::PendingOpFailedAtApply {
                    request_id,
                    op_index,
                    failure,
                });
            }
            // Reconciler shouldn't emit any other variant; debug-assert
            // if it does so we notice if the reconciler grows new
            // outputs without a matching translation here.
            other => {
                debug_assert!(
                    false,
                    "dispatch_overlay_events: unexpected ClientOutput from reconciler: {other:?}",
                );
            }
        }
    }
}

impl Default for ListenHost {
    fn default() -> Self {
        Self::new()
    }
}

// Compile-time Send + Sync assertion for `ListenHost`. The future
// concurrent wrapper (`ConcurrentListenHost`) holds the inner pieces
// across thread boundaries via `parking_lot::Mutex<SimSlot>` +
// `parking_lot::RwLock<ClientServices>`. A regression that breaks
// `Send` / `Sync` fails the build before wrapper code touches it.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ListenHost>();
};
