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
//! // Network layer provides welcome message — initial world subscription
//! // set + the server's current tick. World/segment state arrives via a
//! // follow-up `UniverseSnapshot` (request via `ClientRequestResync`).
//! let outputs = client.process(ClientInput::ReceiveWelcome {
//!     assigned_worlds: vec![],
//!     initial_tick: 0,
//! });
//!
//! // Per-tick loop
//! for output in client.process(ClientInput::ReceiveTick {
//!     tick,
//!     segment_mutations_applied,
//!     world_mutations_applied,
//!     world_checksums,
//! }) {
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
pub mod pending_removals;
mod power_buffer_cache;
mod render_tick;
mod render_view;
mod router_cache;
mod services;
mod spatial_render;
mod station_cache;
mod storage_cache;
pub mod world;
mod world_mutations;

pub use belt_cache::{BeltCacheEntry, DisplayAt, LocalBeltCache};
pub use entity_cache::{EntityCache, SyncFromSegment};
pub use factory_buffer_state_cache::FactoryBufferStateCacheEntry;
pub use factory_cache::FactoryCacheEntry;
pub use fluid_buffer_cache::FluidBufferCacheEntry;
pub use fluid_network_cache::{FluidNetworkPoolCache, FluidNetworkPoolCacheEntry};
pub use power_buffer_cache::PowerBufferCacheEntry;
pub use render_tick::RenderTick;
pub use render_view::{ProjectedFactory, RenderView};
pub use router_cache::RouterCacheEntry;
pub use services::{ClientServices, OverlayRegistries};
pub use spatial_render::{
    GhostRenderEntry, SpatialRenderState, construction_flight_position_at, flight_position_at,
};
pub use station_cache::StationCacheEntry;
pub use storage_cache::StorageCacheEntry;
pub use world::{ClientWorldMut, ClientWorldRef, ObservationMut, ObservationRef, ObservationSet};
use world_mutations::ClientRequestBookkeeping;
pub use world_mutations::{CancelError, SubmissionAck, WorldMutationError, WorldMutator};

/// Errors produced by [`NetworkedClient::subscribe_world`] /
/// [`NetworkedClient::unsubscribe_world`] before the wire request is
/// emitted. The server-side gate covers the
/// bypass path with the same shape; this type is the local-API
/// surface so the embedder can grey out subscription controls.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscribeError {
    /// The client is in `AwaitingResync` — a resync bundle is in
    /// flight. Subscription state will reconcile via the resync's
    /// authoritative `assigned_worlds`; the caller can retry after
    /// the resync clears.
    AwaitingResync,
}

// Full crate re-exports — game clients should depend only on factory-client
pub use factory_core;
pub use factory_spatial;
pub use factory_types;

// Re-export commonly used types for convenience
pub use factory_core::fluid::{
    FluidConnectionMutationResult, FluidConnectionResult, FluidDisconnectionMutationResult,
    FluidDisconnectionResult, FluidFlushResult, FluidNetworkError, FluidNetworkStats,
    FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
pub use factory_core::logistics::{
    MultiStack, ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, Stack,
    StackSizeConfig,
};
pub use factory_core::port::SlotInfo;
pub use factory_core::power::{
    EnergyBufferError, EnergyBufferInfo, NetworkStats, PassiveConsumerError, PassiveConsumerInfo,
    PassiveGeneratorError, PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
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
pub use factory_drone::{
    ConstructionFlightRenderEntry, ConstructionFlightRenderStatus, DroneError, GhostId, GhostSpec,
    GhostState, StationInfo,
};
pub use factory_types::{ResearchContribution, ResearchTypeId};

use std::sync::Arc;

use factory_addon_types::{AddonTag, AlignedVec, decode_addon_frame};
use factory_core::world::{Universe, UniverseContext};
use factory_dimensional_storage::{DimensionalPoolMirror, DimensionalWireError};
use factory_drone::{CargoDropped, ConstructionEvent, SPATIAL_ADDON_TAG, SpatialSim};
use factory_drone_protocol::{
    CapacityUpdate, DroneSegmentOutputs, SpatialTick, SpatialUniverseContext, SpatialWorldBundle,
};
use factory_protocol::mutation::{
    AppliedSegmentMutation, SegmentMutationErrorKind, SegmentMutationRejected,
    SegmentMutationRequest, SegmentMutationScheduled,
};
use factory_protocol::power_topology::{
    AppliedWorldMutation, WorldMutationErrorKind, WorldMutationRejected, WorldMutationRequest,
    WorldMutationScheduled,
};
use factory_protocol::{
    AppliedMappings, CancelScheduledMutation, CancellationReason, Cancelled,
    ScheduledMutationHandle, SubscribeRejected, SubscribeRejectionReason, SubscribeWorld,
    UnsubscribeWorld, WorldSubscribed, WorldUnsubscribed,
};
use factory_types::{
    ClientRequestId, DroneNetworkId, FactoryRef, SegmentId, SlotBankRef, SlotLimitConfigId, Ticks,
    TransportCostConfigId, WorldId,
};
use tracing::{info, warn};

/// Current state of the client subsystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientState {
    /// Waiting for welcome message from server (networked mode).
    AwaitingWelcome,
    /// Running simulation (ready to process ticks).
    Running,
    /// Disconnected from server.
    Disconnected,
}

/// Input events processed by the client subsystem.
///
/// Note: Does not implement `Clone` or `Debug` because `Segment` doesn't.
pub enum ClientInput {
    /// Received welcome message from server: the client's initial world
    /// subscription set and the current server tick.
    ReceiveWelcome {
        assigned_worlds: Vec<WorldId>,
        initial_tick: Ticks,
    },
    /// Received tick data from server.
    ///
    /// The per-tick drone outputs ride
    /// the paired [`Self::ReceiveAddonTick`], which the server emits
    /// **immediately before** this `ReceiveTick` (same `tick`) so the
    /// client ingests them (via `apply_drone_outputs`) before this
    /// input advances the sim.
    ReceiveTick {
        tick: Ticks,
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
    /// Per-tick addon envelope, paired with [`Self::ReceiveTick`] — the
    /// generic per-tick wire frame. The server emits it
    /// **immediately before** the paired `ReceiveTick` for the same
    /// `tick`; the client decodes `payload` by `tag` and applies the
    /// addon's per-tick outputs (at N=1 the spatial `SpatialTick`'s
    /// `drone_outputs` — enqueue flight events / queue demand-expired
    /// applies) on receipt, before the paired `ReceiveTick` advances the
    /// sim — the "addon outputs applied before `core.run()`" ordering.
    /// Replay rejection runs at the bundle level via the decoded payload's
    /// own cursor (`SpatialTick::tick`; `ReceiveTick.tick` is not consulted).
    ReceiveAddonTick { tag: AddonTag, payload: AlignedVec },
    /// Received a mutation scheduled broadcast from server.
    ReceiveSegmentMutationScheduled(SegmentMutationScheduled),
    /// Received a mutation rejection from server (for our request).
    ReceiveSegmentMutationRejected(SegmentMutationRejected),
    /// Received a power-topology scheduled broadcast from server.
    ReceiveWorldMutationScheduled(WorldMutationScheduled),
    /// Received a power-topology rejection from server (for our request).
    ReceiveWorldMutationRejected(WorldMutationRejected),
    /// Received a scheduled addon-tier mutation broadcast from server —
    /// the generic inbound schedule broadcast. Parallel to
    /// [`Self::ReceiveSegmentMutationScheduled`] for the addon wire
    /// family. The client decodes `payload` by `tag` (at N=1 a
    /// `SpatialSegmentMutationScheduled`) and queues the entry into
    /// `scheduled_spatial` keyed by `apply_at_tick`; at apply tick,
    /// `apply_scheduled_spatial_mutations_impl` drains it and calls
    /// `apply_wire_spatial_segment_batch` (the same function the server's
    /// apply pipeline calls — lockstep).
    ReceiveAddonScheduled { tag: AddonTag, payload: AlignedVec },
    /// Received an addon-tier mutation rejection from server (for our
    /// request) — the generic inbound reject. Parallel to
    /// [`Self::ReceiveSegmentMutationRejected`] for the addon wire
    /// family. `payload` decodes (by `tag`) to the typed schedule-time
    /// rejection (at N=1 a `SpatialSegmentMutationRejected` carrying a
    /// `SpatialMutationRejectionReason`); apply-time per-op failures
    /// surface on the per-tick addon frame instead.
    ReceiveAddonMutationRejected { tag: AddonTag, payload: AlignedVec },
    /// Server-origin universe-tier mutation scheduled for a
    /// future tick. Universally broadcast — every connected client
    /// queues the entry by its `apply_at_tick` and applies
    /// deterministically when the local sim reaches that tick. No
    /// originator field is carried on the wire; universe ops are
    /// server-origin only.
    ReceiveUniverseMutationScheduled(factory_protocol::mutation::UniverseMutationScheduled),
    /// Server-applied universe-tier mutation at the named
    /// tick. Carries id mappings the local apply path uses to mirror
    /// the server's mintings (today empty — neither `SetResearchCap`
    /// nor `UpdateResearchBlocked` mints IDs).
    ReceiveUniverseMutationApplied(factory_protocol::mutation::AppliedUniverseMutation),
    /// Received a cancel-broadcast from the server. Client drops the
    /// matching handle from its scheduled-mutation queue (either family)
    /// and, if it was the originator, clears the entry from its pending
    /// request map. Surfaces to the game layer as
    /// [`ClientOutput::Cancelled`] for animation teardown.
    ReceiveCancelled(Cancelled),
    /// Universe-tier boot/replace payload. Arrives once
    /// immediately after [`Self::ReceiveWelcome`] and
    /// at the start of every full-resync stream. Applied via
    /// [`Universe::apply_universe_context`] (REPLACE semantics) so the
    /// client universe-tier state lockstep with the server in one shot.
    ReceiveUniverseContext { context: Box<UniverseContext> },
    /// Universe-tier addon boot/replace payload, paired with
    /// [`Self::ReceiveUniverseContext`] — the generic universe-tier resync
    /// frame. The server emits it **immediately before** the
    /// paired `ReceiveUniverseContext` at welcome / full-resync; the client
    /// decodes `payload` by `tag` (at N=1 a `SpatialUniverseContext`) and
    /// applies it via [`SpatialSim::apply_spatial_universe_context`] (the
    /// two appliers touch disjoint state, so order is immaterial). The
    /// client also reads `spatial.assigned_worlds` /
    /// `spatial.last_drone_apply_tick` off this half (the authoritative
    /// subscription stamp).
    ReceiveAddonUniverseContext { tag: AddonTag, payload: AlignedVec },
    /// Per-world snapshot bundle. Arrives one per
    /// subscribed world during a resync stream (after
    /// `SendUniverseContext` on full resync, by itself on
    /// subscribe-driven resync). Applied via
    /// [`Universe::apply_world_snapshot`] (REPLACE) and the SimState
    /// pending-mutation rehydrate path. The paired per-world
    /// drone/spatial half arrives in the immediately-preceding
    /// [`Self::ReceiveAddonWorldSnapshot`]; this (core) input is the
    /// trigger that pairs them and runs the defer-or-apply decision.
    ReceiveWorldSnapshot {
        bundle: Box<factory_protocol::WorldSnapshotBundle>,
    },
    /// Per-world addon resync payload, paired with
    /// [`Self::ReceiveWorldSnapshot`] — the generic per-world resync
    /// frame. The server emits it **immediately before** the paired
    /// `ReceiveWorldSnapshot` for the same `world`; the client stashes the
    /// frame (keyed by `(world, tag)`) and the paired `ReceiveWorldSnapshot`
    /// (the trigger) pops every registered addon's stashed frame for that
    /// world and applies all halves together (core then addon — the spatial
    /// `apply_spatial_world_bundle` consumes the `existing_segments` the
    /// core `apply_world_snapshot` returns). `payload` decodes (by `tag`)
    /// to the typed bundle (at N=1 a `SpatialWorldBundle`).
    ReceiveAddonWorldSnapshot {
        tag: AddonTag,
        world: WorldId,
        payload: Box<AlignedVec>,
    },
    /// Resync stream terminator. Drains the buffered-inputs
    /// queue (catch-up), resets `sim_state.assigned_worlds` from the
    /// bundled authoritative subscription set, and clears
    /// `awaiting_resync`. `kind` branches the drain filter (full vs
    /// subscribe-driven); see
    /// [`factory_protocol::ResyncKind`] for the semantic split.
    ReceiveResyncComplete {
        at_tick: Ticks,
        worlds: Vec<WorldId>,
        assigned_worlds: Vec<WorldId>,
        kind: factory_protocol::ResyncKind,
    },
    /// Server confirmed a world subscription. Client mirrors the world
    /// into its local universe (with placeholder coords; the next
    /// `ReceiveWorldSnapshot` overwrites with real state) and adds it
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
    /// Client is ready (initial tick synced; world state arrives via the
    /// subscribe → snapshot path).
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
    /// Send an addon-tier mutation request to the server — the generic
    /// outbound wire request. Mirrors
    /// [`Self::SendSegmentMutationRequest`] for the addon wire family. The
    /// embedder ships `payload` (the rkyv-encoded typed request — at N=1 a
    /// `SpatialSegmentMutationRequest`, `tag` 0) to the server's
    /// `ServerInput::ClientAddonMutation`. The encode is done by the
    /// client's thin layer at request time; the client core never names the
    /// typed request.
    SendAddonMutationRequest { tag: AddonTag, payload: AlignedVec },
    /// A spatial-segment mutation we
    /// requested was accepted and scheduled by the server. Mirrors
    /// [`Self::SegmentMutationAccepted`].
    SpatialMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
    },
    /// A spatial-segment mutation we
    /// requested was rejected by the server (schedule-time only —
    /// per-op apply-time failures surface on
    /// `SpatialTick.spatial_segment_mutations_applied`).
    SpatialMutationRejected {
        request_id: u64,
        error: factory_drone::mutation::SpatialMutationRejectionReason,
    },
    /// A spatial-segment mutation was
    /// applied at this tick. Carries the per-op failures (which may
    /// be empty if all ops applied cleanly).
    SpatialMutationApplied(Box<factory_drone::mutation::AppliedSpatialSegmentMutation>),
    /// A client-originated ghost mutation we requested was accepted and
    /// scheduled by the server. Mirrors
    /// [`Self::SpatialMutationAccepted`]; world-scoped.
    GhostMutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
    },
    /// A client-originated ghost mutation was applied at this tick.
    /// Carries the per-op failures + allocated `GhostId`s; the
    /// eager `pending_ghost_constructions` placeholder is torn down by
    /// handle-match when this lands. Mirrors [`Self::SpatialMutationApplied`].
    GhostMutationApplied(Box<factory_drone::mutation::AppliedGhostMutation>),
    /// A client-originated ghost mutation we requested was rejected by the
    /// server at schedule time (whole-request abort, never
    /// per-op). Mirrors [`Self::SpatialMutationRejected`].
    GhostMutationRejected {
        request_id: u64,
        error: factory_drone::mutation::GhostMutationRejectionReason,
    },
    /// A scheduled mutation (segment or power-topology) was cancelled
    /// before its `apply_at_tick`. Emitted to every client — originators
    /// tear down any locally-shown ghost; non-originators roll back any
    /// pre-apply animation. `reason` distinguishes server-initiated
    /// cancels (e.g. construction-drone pickup) from client-initiated.
    Cancelled {
        handle: ScheduledMutationHandle,
        reason: CancellationReason,
    },
    /// A construction ghost's born-config build failed —
    /// **observational**. The ghost is torn down by the unconditional handle-match
    /// teardown (for an `AddFailed`); this notifies the embedder of the outcome so
    /// it can surface it / re-place. Never carries a hashed effect.
    GhostBuildFailed {
        ghost_id: factory_drone::GhostId,
        reason: factory_drone::GhostBuildFailureReason,
    },
    /// A construction drone's dispatch aborted at the material pickup —
    /// **observational**. The ghost itself is untouched: it
    /// fell back to `Intent` and rejoins the build queue for a later
    /// re-dispatch (a pickup line bounced on a re-typed depot slot, or
    /// the post-wave checked reserve lost the belt race); the drone turns
    /// around and any debited lines fly home as deposit-backs. The state
    /// changes are replicated/recomputed on every peer regardless — this
    /// only notifies the embedder (toast/log) without diffing ghost
    /// states. Never a hashed effect.
    ConstructionDispatchAborted {
        ghost_id: factory_drone::GhostId,
        world: factory_types::WorldId,
    },
    /// In-flight drone cargo left the simulation deterministically —
    /// **observational**. A PULL delivery bounced (the demander/home slot was
    /// retyped mid-flight), a PUSH carry-home redirect re-bounced (the owner
    /// slot was also retyped), or a station was removed with cargo aboard; the
    /// addon drops the cargo rather than scheduling a new
    /// return flight. The drop itself is on the deterministic path (omission of
    /// re-issue on every peer); this only notifies the embedder, which decides
    /// drop-vs-disappear (e.g. spawn a ground pickup). Never a hashed effect.
    CargoDropped {
        correlation: factory_types::RequestId,
        /// The station the drop is attributed to: the flight's owner/home for
        /// a PULL bounce or a PUSH re-bounce; the demander where the original
        /// deposit bounced when a PUSH carry-home redirect could not complete;
        /// the removed owner/home for a station-removal drop.
        station: factory_types::SlotBankRef,
        item: factory_types::ItemType,
        qty: u16,
    },
    /// A compiled segment reverted to interpreted execution this tick.
    /// **Observational, no wire** — every peer's own core computes its
    /// decompiles identically (a replicated compile trigger + deterministic
    /// runtime/mutation decompiles), so this is emitted locally from the
    /// mirror tick, nothing crosses the wire. Unlike the ambient
    /// observational family (`CargoDropped` etc.), this is the delayed
    /// lifecycle completion of a *user-initiated* compile op — the one-shot
    /// feedback loop (compile → learn it reverted → re-compile) — so the UI
    /// can surface "your segment decompiled: `<reason>`". `reason` carries the
    /// attributing factory/storage where relevant.
    SegmentDecompiled {
        segment: factory_types::SegmentId,
        reason: factory_core::world::DecompileReason,
    },
    /// A segment transitioned interpreted→compiled this tick — the mirror of
    /// `SegmentDecompiled`. **Observational, no wire**: every peer's own core
    /// computes the same compiles (a replicated `CompileSegment` trigger or the
    /// deterministic sticky-recompile attempt pass), so this is emitted locally
    /// from the mirror tick. `trigger` distinguishes a user compile
    /// (`UserRequested`) from a sticky auto-recompile (`StickyRecompile`) so the
    /// UI can surface "your segment recompiled itself". A zero-lifetime sticky
    /// recompile (compiled then decompiled the same tick) is suppressed on both
    /// peers and produces no event here.
    SegmentCompiled {
        segment: factory_types::SegmentId,
        trigger: factory_core::world::CompileTrigger,
    },
    /// Tick completed locally.
    TickCompleted { tick: Ticks },
    /// Local per-world hash diverged from an authoritative checksum
    /// broadcast in `ServerTick::world_checksums`, or the client did not
    /// recognize a world the server checksummed. Game layer should
    /// forward this to the server as `ServerInput::ClientRequestResync
    /// { at_tick, local_checksum, world_subset }` so the server ships a
    /// fresh resync stream. `local_checksum` is `Some(hash)` on a hash
    /// mismatch and `None` on structural divergence (the client doesn't
    /// know about the world at all). The client auto-rate-limits: no
    /// further `RequestResync` outputs fire until the snapshot arrives
    /// and clears the in-flight flag.
    ///
    /// **`world_subset`** discriminates the resync flavor.
    /// `None` requests a full resync (server emits SendUniverseContext +
    /// per-world bundles); `Some(ws)` is subscribe-driven (server emits
    /// per-world bundles for `ws` only, no SendUniverseContext).
    RequestResync {
        at_tick: Ticks,
        local_checksum: Option<u64>,
        world_subset: Option<Vec<WorldId>>,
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
    /// A resync stream's state is now fully installed locally through
    /// `at_tick` — the barrier at which an embedder-side out-of-band
    /// subsystem that replicates its own state (the documented combat
    /// pattern) must install its own barrier snapshot, so its clients read
    /// factory state and subsystem state from the same tick. The uniform
    /// contract across both flavors is: **when this fires, the affected worlds'
    /// factory state has been installed through `at_tick` — align your
    /// subsystem now.** (Degenerate stream edge cases — a bundle warn-dropped
    /// for an unknown world, or one that fails to apply — still fire the signal
    /// at the same barrier point; it marks "the resync reached `at_tick`", so a
    /// subsystem should tolerate a world it expected being absent rather than
    /// treating the event as a guarantee every bundle materialized.) Emission
    /// timing differs by flavor because the two install their state at
    /// different points:
    ///
    /// - **`Full`** (checksum-mismatch recovery): the first output of the
    ///   `ReceiveResyncComplete` batch, ahead of the buffered-input replay.
    ///   `apply_universe_context` already installed the universe and jumped
    ///   the cursor to `at_tick`, and stale buffered inputs at or before
    ///   `at_tick` are discarded, so every replayed output that follows is
    ///   genuinely post-barrier.
    /// - **`SubscribeDriven`** (world materialization — including the initial
    ///   subscribe → snapshot path, the "world fully loaded" signal): the new
    ///   world's bundle is **deferred** until the universe cursor reaches its
    ///   `at_tick`, so this is emitted immediately after the install effects are
    ///   observable — anchored to the install, never before it. Usually that is
    ///   a later tick batch (the cursor advances toward `at_tick` over
    ///   subsequent ticks); it can instead land at the **tail** of the
    ///   `ReceiveResyncComplete` batch when the cursor is already at `at_tick`
    ///   (the post-drain defensive install) or when the stream shipped no bundle
    ///   at `at_tick` (the zero-bundle fallback). It is never in the batch
    ///   *ahead* of the buffered-input replay the way `Full` is.
    ///
    /// `assigned_worlds` is deliberately not carried: it is already
    /// reconciled before this fires and is queryable via
    /// [`NetworkedClient::assigned_worlds`]. **No wire type** — this is a
    /// client-boundary output; `at_tick` and `kind` already ride
    /// [`ClientInput::ReceiveResyncComplete`].
    ResyncCompleted {
        at_tick: Ticks,
        kind: factory_protocol::ResyncKind,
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
    /// Replay-rejection cursor for `DroneSegmentOutputs` bundles: the
    /// `ServerTick.tick` of the most recently applied bundle. Each
    /// incoming bundle whose `tick <= last_drone_apply_tick` is
    /// dropped (with a warn) before any per-kind dispatch runs — this
    /// catches replay and post-snapshot stale emissions in one place.
    ///
    /// Initialised to `0` (the pre-tick-1 value) at construction; on
    /// snapshot rehydrate it's reseeded from `UniverseSnapshot.current_tick`
    /// so any wire bundle from before the snapshot's tick is retroactively
    /// rejected.
    ///
    /// With reliable in-order transport (TCP/QUIC) and one
    /// `ServerTick` per simulation tick, this single cursor is all the
    /// replay protection drone outputs need; per-message wire
    /// sequences would only catch object-reuse server bugs that are
    /// obvious in review. See `docs/claude/drone-subsystem.md` §6.
    pub(crate) last_drone_apply_tick: Ticks,
    /// Cancellations queued by their `cancel_at_tick`.
    /// Receipt of [`Cancelled`] queues an entry here; the per-tick
    /// drain (mutation pump) removes the matching handle from the
    /// scheduled queues at the queued tick. Synchronizes cancellation
    /// fan-out across clients with different RTTs — every participant
    /// drops the entry at the same simulation tick.
    pub(crate) pending_cancellations:
        std::collections::BTreeMap<Ticks, Vec<(ScheduledMutationHandle, CancellationReason)>>,
    /// Transient handoff slot between the sim phase
    /// ([`tick_sim_inner`]) and the post-sync phase
    /// ([`handle_tick_post_sync_phase_inner`]). The sim phase drains
    /// the queue and accumulates drained `(handle, reason)` pairs
    /// here; the post-sync phase runs overlay + pending-construction
    /// teardown and emits one [`ClientOutput::Cancelled`] per entry,
    /// then clears the slot. Always empty between ticks.
    pub(crate) drained_cancellations_this_tick: Vec<(ScheduledMutationHandle, CancellationReason)>,
    /// Transient handoff slot for the per-world
    /// SPATIAL checksums received on `SpatialTick.spatial_world_checksums`
    /// (the spatial sibling of `ServerTick.world_checksums`). The paired
    /// `ReceiveAddonTick` handler ([`NetworkedClient::handle_spatial_tick`]
    /// and the `concurrent.rs` mirror) stashes the value here so the
    /// post-sync phase ([`handle_tick_post_sync_phase_inner`]) can
    /// fold it into the desync-detection loop alongside the core
    /// `world_checksums` plumbed through [`NetworkedClient::handle_tick`]
    /// from `ReceiveTick`. Cleared (`take`d into a local) at compare
    /// time so an off-cadence tick (empty payload) overwrites it
    /// cleanly. Empty between ticks except during the
    /// SpatialTick→ReceiveTick window (which is always within a single
    /// process step since the server emits the pair back-to-back).
    pub(crate) pending_spatial_world_checksums: Arc<[(WorldId, u64)]>,
    /// Wire-input buffer for state-mutating ClientInputs
    /// arriving while `awaiting_resync == true`. Resync-bundle inputs
    /// (`ReceiveUniverseContext`, `ReceiveWorldSnapshot`,
    /// `ReceiveResyncComplete`) and pure-rejection inputs apply
    /// immediately; everything else queues here and drains on
    /// `ReceiveResyncComplete` in FIFO order. Pre-snapshot ServerTicks
    /// (`tick <= T_snap`) are discarded during drain.
    pub(crate) buffered_inputs: std::collections::VecDeque<ClientInput>,
    /// Bundles whose `at_tick` is ahead of
    /// `universe.current_tick()` at receive time. Applied when the
    /// universe cursor reaches the named tick (in
    /// [`NetworkedClient::handle_tick`] after the sim phase
    /// advances). Subscribe-driven resync pushes here so old-world
    /// segments aren't stranded behind a `set_current_tick` jump.
    /// Full resync applies bundles immediately because
    /// `apply_universe_context` advanced the cursor to the bundle's
    /// `at_tick` first.
    ///
    /// Each entry is the
    /// `(WorldSnapshotBundle, SpatialWorldBundle)` **pair** — the two
    /// halves defer and apply together (core then spatial, since
    /// `apply_spatial_world_bundle` consumes the `existing_segments`
    /// the core `apply_world_snapshot` returns).
    pub(crate) deferred_world_bundles: std::collections::BTreeMap<
        Ticks,
        Vec<(
            factory_protocol::WorldSnapshotBundle,
            factory_drone_protocol::SpatialWorldBundle,
        )>,
    >,
    /// The per-world `SpatialWorldBundle`
    /// half, stashed on `ReceiveAddonWorldSnapshot` (which the
    /// server emits **immediately before** the paired
    /// `ReceiveWorldSnapshot`) and popped by the paired
    /// `ReceiveWorldSnapshot` — the core half is the trigger that runs
    /// the defer-or-apply decision on the pair. Keyed by `world_id`
    /// (the resync stream interleaves at most one in-flight spatial
    /// half per world; reliable in-order transport keeps the paired
    /// core half the very next world bundle). Always empty between
    /// resync streams.
    pub(crate) pending_spatial_world_bundles:
        std::collections::BTreeMap<WorldId, factory_drone_protocol::SpatialWorldBundle>,
    /// Deferred drone/spatial ingest stash. The paired
    /// `ReceiveAddonTick` handler ([`apply_drone_outputs`]) performs
    /// the bundle-level replay guard + cursor advance and, on pass,
    /// stashes the validated `(server_tick, DroneSegmentOutputs)` here
    /// instead of ingesting immediately. [`tick_sim_inner`] consumes it
    /// (`take`) **after** the four mutation-apply families and before
    /// `spatial.tick`, so the flight-commit energy reservation + the
    /// station-generation
    /// ABA stamps read **post-mutation** universe state — symmetric with
    /// the server's `enqueue_outputs` (which runs after
    /// `execute_tick_impl`'s mutation apply). An inline pre-mutation
    /// ingest would let a same-tick `[remove X, add@slotX]` slot
    /// reuse + a same-tick flight with `src.local == X` make the client
    /// reserve/stamp OLD while the server reserved/stamped NEW →
    /// `reserved_energy` (state-hashed) desync.
    ///
    /// `current_tick` is unchanged between the stash site and the consume
    /// site (no `advance_tick` between), so the past-tick guard, enqueue
    /// ticks, and same-tick drain semantics match an
    /// inline ingest — only the *state* the ingest reads is
    /// post-mutation. Always `None` between the consume and
    /// the next `ReceiveAddonTick`; cleared on full resync /
    /// context-install (the stash references pre-resync state — see
    /// [`handle_universe_context_inner`] /
    /// [`handle_spatial_universe_context_inner`] and the `ReceiveResyncComplete`
    /// Full branch).
    pub(crate) pending_drone_ingest: Option<(Ticks, DroneSegmentOutputs)>,
    /// Wire-carried supplier capacity, stashed under the
    /// SAME replay gate + at the SAME `ReceiveAddonTick` as
    /// [`Self::pending_drone_ingest`] and consumed at the SAME post-mutation
    /// point in `tick_sim_inner` — handed to
    /// [`factory_drone::SpatialSim::ingest_wire_capacity`] just before the
    /// paired `tick()`, which merges it into the local gather (`local ⧺ wire`)
    /// inside `sync_capacity_and_swap`. Cleared at every site that clears
    /// `pending_drone_ingest` (full resync / context-install / disconnect).
    pub(crate) pending_capacity_updates: Option<(Ticks, Arc<[CapacityUpdate]>)>,
    /// Wire-carried supplier evictions, stashed under the
    /// SAME replay gate + at the SAME `ReceiveAddonTick` as
    /// [`Self::pending_capacity_updates`] but consumed EARLIER in the paired
    /// `tick()` — handed to [`factory_drone::SpatialSim::ingest_wire_evictions`]
    /// just before the run, which applies it in `pre_core` (before demand-gen)
    /// so a removed supplier is dropped from the demander's sub-cache the same
    /// tick the server evicted it. Cleared at every site that clears
    /// `pending_capacity_updates` (full resync / context-install / disconnect).
    pub(crate) pending_supplier_evictions: Option<(Ticks, Arc<[SlotBankRef]>)>,
    /// Wire-carried construction-ghost events, stashed under the
    /// SAME replay gate + at the SAME `ReceiveAddonTick` as
    /// [`Self::pending_drone_ingest`] and consumed at the SAME post-mutation
    /// point in `tick_sim_inner` (before the mirror's `CompositionDriver::run`,
    /// symmetric with the server placing ghosts in its decider's `pre_core`).
    /// `GhostPlaced` events push the mirror row + build-queue entry;
    /// `GhostCommitting` events record the `add_handle → ghost` link in
    /// [`Self::ghost_add_handles`]. Cleared at every site that clears
    /// `pending_drone_ingest` (full resync / context-install / disconnect).
    pub(crate) pending_construction_ingest: Option<(Ticks, Arc<[ConstructionEvent]>)>,
    /// Wire-carried cargo-drop notifications, stashed under the SAME
    /// replay gate + at the SAME `ReceiveAddonTick` as
    /// [`Self::pending_construction_ingest`] and drained at the SAME
    /// post-mutation point in `tick_sim_inner`, surfaced as
    /// [`ClientOutput::CargoDropped`]. Purely observational (no hashed effect),
    /// so its only job is to reach the embedder. Cleared at every site that
    /// clears `pending_drone_ingest` (full resync / context-install /
    /// disconnect).
    pub(crate) pending_cargo_dropped: Option<(Ticks, Arc<[CargoDropped]>)>,
    /// **Client mirror of the construction-bridge linkage**:
    /// born-config `Add` handle → the ghost it builds, learned from the
    /// broadcast `GhostCommitting`. Used for handle-match teardown: when the
    /// `Add`'s authoritative `AppliedSegmentMutation` lands, the matching
    /// ghost is dropped from the mirror at that same apply tick (the real
    /// entity appears the same tick → no flicker). Render-side transient —
    /// never hashed (the server's twin index is likewise unhashed); the
    /// hashed ghost rows + build queue ride the resync carriers instead.
    pub(crate) ghost_add_handles: std::collections::HashMap<ScheduledMutationHandle, GhostId>,
    /// **Per-tick stash for the ghost id_mappings drift check**.
    /// The authoritative `(handle, id_mappings)` of this tick's
    /// `SpatialTick.ghost_mutations_applied`, captured in `handle_spatial_tick`
    /// (the `ReceiveAddonTick`, which lands *before* the paired `ReceiveTick`)
    /// and drained in `handle_tick_post_sync_phase_inner` — *after* the sim
    /// phase's local ghost apply has populated `requests.ghost_handle_mappings`,
    /// so the cross-check actually has a local entry to compare against. Mirrors
    /// the segment family's drift detection. Reassigned fresh each
    /// `ReceiveAddonTick` (no stale carry-forward); never hashed/saved.
    pub(crate) pending_ghost_mapping_crosscheck: Vec<(
        ScheduledMutationHandle,
        factory_drone::mutation::GhostIdMappings,
    )>,
    /// Pending subscribe-driven resync completions, keyed by the resync's
    /// `at_tick`. Stashed at `ReceiveResyncComplete { SubscribeDriven }` (whose
    /// new-world bundle defers until the universe cursor reaches `at_tick`) and
    /// drained by **two** consumers, whichever reaches `at_tick` first: the
    /// normal path is [`apply_deferred_world_bundles_inner`] the moment it
    /// installs the bundle at that tick; the fallback is
    /// [`handle_resync_complete_post_drain_inner`] at the tail of the
    /// `ReceiveResyncComplete` batch, for the zero-bundle case where the resync
    /// shipped no bundle at `at_tick` (nothing for the first consumer to
    /// install). Draining emits the [`ClientOutput::ResyncCompleted`] barrier
    /// signal. A **set** (not a single slot) so overlapping subscribe-driven
    /// resyncs at *distinct* `at_tick`s each fire their own completion instead
    /// of the second overwriting the first; two resyncs landing on the *same*
    /// `at_tick` coalesce to one entry ⇒ one completion (the second `insert` is
    /// a no-op), which is correct — a single install at that tick is the single
    /// barrier. A later `Full` resync supersedes and clears it (alongside
    /// `deferred_world_bundles` — the Full context/bundles are
    /// world-set-authoritative); disconnect and welcome clear it with the other
    /// per-session bookkeeping. Purely a client-boundary signal — never hashed,
    /// never saved, no determinism surface.
    pub(crate) pending_subscribe_resync_completions: std::collections::BTreeSet<Ticks>,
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
    /// The paired spatial/drone driver.
    /// `SimHost{universe}` stays in `factory-core` (the forbidden
    /// core→spatial edge), so the client owns this sibling and threads
    /// it alongside `host`. The mode tracks the paired `Universe`'s
    /// `is_client_mirror`: `new()` pairs `Universe::new_client()` ⇒
    /// [`SpatialSim::new_client_mirror`] (scheduler does not run —
    /// drone outputs arrive on the wire); `new_standalone()` pairs the
    /// server-mode `Universe::new()` ⇒ [`SpatialSim::new`].
    spatial: SpatialSim,
}

/// The client-side addon collection: a **borrowing view** over the paired
/// addon(s), quarantining the concrete addon type out of the client's tick
/// path. Mirror of `factory_server::ServerAddons`.
///
/// At N=1 it borrows the single paired [`SpatialSim`]. Constructed at the
/// [`NetworkedClient::tick_sim`] / `factory-host` listen-host tick boundary
/// from a `&mut SpatialSim` and threaded through [`tick_sim_inner`]; the
/// tick drive goes through `tick_slice` and the apply-pipeline / ingest
/// helpers reach the addon through `spatial_mut`, so `tick_sim_inner` never
/// names `SpatialSim`. The inbound wire frames are decoded + applied by the
/// thin-layer handlers on [`NetworkedClient`] (`apply_addon_*`), the analog
/// of `ServerAddons`'s produce methods.
pub struct ClientAddons<'a> {
    spatial: &'a mut SpatialSim,
}

impl<'a> ClientAddons<'a> {
    /// Wraps the paired spatial driver as the N=1 addon collection.
    pub fn new(spatial: &'a mut SpatialSim) -> Self {
        Self { spatial }
    }

    /// The per-tick `&mut [&mut dyn Addon]` slice the
    /// [`factory_composition::CompositionDriver`] ticks. At N=1 a
    /// single-element array over the paired spatial driver.
    fn tick_slice(&mut self) -> [&mut dyn factory_composition::Addon; 1] {
        [self.spatial]
    }

    /// Mutable access to the paired spatial driver for the apply-pipeline /
    /// ingest helpers that thread the addon (`apply_scheduled_*_impl`,
    /// `ingest_drone_outputs`, `ingest_wire_capacity`).
    fn spatial_mut(&mut self) -> &mut SpatialSim {
        self.spatial
    }
}

/// Transient bundle of `&mut Universe + &mut ClientServices` for the few
/// remaining single-segment cache-sync paths (e.g.
/// [`ClientView::commit_segment_batch`]).
///
/// The full three-phase tick path lives on [`NetworkedClient::tick_sim`] /
/// [`NetworkedClient::sync_render_caches`] and bypasses `ClientView` entirely.
/// Constructed by [`NetworkedClient::view_mut`] and by
/// `factory-host::ListenHost::client_view`.
pub struct ClientView<'a> {
    universe: &'a mut Universe,
    services: &'a mut ClientServices,
    /// The paired spatial driver, threaded
    /// alongside `universe` so [`Self::commit_segment_batch`] routes
    /// through [`SpatialSim::commit_segment_batch_paired`].
    spatial: &'a mut SpatialSim,
}

impl NetworkedClient {
    /// Creates a new networked client (starts in `AwaitingWelcome` state).
    ///
    /// Constructs a client-mirror [`Universe`] (`Universe::new_client`)
    /// paired with a mirror [`SpatialSim`] ([`SpatialSim::new_client_mirror`]),
    /// so [`SpatialSim::tick`] does not advance drone-network scheduler
    /// state — drone outputs arrive on the wire and apply through the
    /// `Universe::ingest_*` siblings before each tick. See
    /// `docs/claude/drone-subsystem.md` §2 for the design.
    ///
    /// `new_standalone` keeps server-mode for in-process / listen-host
    /// embedders that own a server-authoritative universe locally.
    pub fn new() -> Self {
        Self {
            host: factory_core::SimHost::new(Universe::new_client()),
            spatial: SpatialSim::new_client_mirror(),
            sim_state: SimState {
                state: ClientState::AwaitingWelcome,
                requests: ClientRequestBookkeeping::default(),
                awaiting_resync: false,
                my_client_id: None,
                world_sync_scratch: Vec::new(),
                assigned_worlds: Vec::new(),
                next_client_request_id: 0,
                last_drone_apply_tick: 0,
                pending_cancellations: std::collections::BTreeMap::new(),
                drained_cancellations_this_tick: Vec::new(),
                pending_spatial_world_checksums: Arc::from(Vec::new()),
                buffered_inputs: std::collections::VecDeque::new(),
                deferred_world_bundles: std::collections::BTreeMap::new(),
                pending_spatial_world_bundles: std::collections::BTreeMap::new(),
                pending_drone_ingest: None,
                pending_capacity_updates: None,
                pending_supplier_evictions: None,
                pending_construction_ingest: None,
                pending_cargo_dropped: None,
                ghost_add_handles: std::collections::HashMap::new(),
                pending_ghost_mapping_crosscheck: Vec::new(),
                pending_subscribe_resync_completions: std::collections::BTreeSet::new(),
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
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        Self {
            host: factory_core::SimHost::new(universe),
            spatial: SpatialSim::new(),
            sim_state: SimState {
                state: ClientState::Running,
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
                last_drone_apply_tick: 0,
                pending_cancellations: std::collections::BTreeMap::new(),
                drained_cancellations_this_tick: Vec::new(),
                pending_spatial_world_checksums: Arc::from(Vec::new()),
                buffered_inputs: std::collections::VecDeque::new(),
                deferred_world_bundles: std::collections::BTreeMap::new(),
                pending_spatial_world_bundles: std::collections::BTreeMap::new(),
                pending_drone_ingest: None,
                pending_capacity_updates: None,
                pending_supplier_evictions: None,
                pending_construction_ingest: None,
                pending_cargo_dropped: None,
                ghost_add_handles: std::collections::HashMap::new(),
                pending_ghost_mapping_crosscheck: Vec::new(),
                pending_subscribe_resync_completions: std::collections::BTreeSet::new(),
            },
            services: ClientServices::new(),
        }
    }

    /// The client mirror of the universe-wide dimensional-storage pool —
    /// read the replicated advisory `{buckets, caps}` (balances + caps)
    /// for UI. The endpoint *storages* themselves are lockstep-replicated core
    /// state (contents / fullness / the per-slot item-lock come free through
    /// the storage cache); this mirror adds only the off-segment-wire
    /// aggregates. Empty until the first `SendDimensional` snapshot is applied.
    pub fn dimensional(&self) -> &DimensionalPoolMirror {
        self.services.dimensional()
    }

    /// Apply an advisory dimensional-pool wire payload the embedder
    /// received from the server — a `SendDimensional` snapshot (REPLACE, at
    /// welcome / full-resync) or a `BroadcastDimensional` delta (merge). Updates
    /// the mirror read via [`Self::dimensional`]. This is **advisory** off the
    /// lockstep wire (no determinism, §6), so it is independent of the tick /
    /// resync apply path — the embedder routes the payload bytes here directly.
    pub fn apply_dimensional_advisory(
        &mut self,
        payload: &[u8],
    ) -> Result<(), DimensionalWireError> {
        self.services.apply_dimensional_advisory(payload)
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
            spatial: &mut self.spatial,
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
    ///
    /// A [`RenderView`] also cannot reach the **sim half**: it borrows only
    /// `&ClientServices` (the services-resident render projections), never the
    /// [`SpatialSim`]. Renderers read flights / construction / ghosts off the
    /// projection — never the sim registries, and never the sim lock (the
    /// *placement* law of the client-addon render half, see
    /// [`SpatialRenderState`]). There is no `spatial()` accessor on a view;
    /// this second compile-fail pins that the render surface stays sim-free, so
    /// widening the view to hand out `SpatialSim` breaks the build:
    ///
    /// ```compile_fail
    /// use factory_client::NetworkedClient;
    /// let client = NetworkedClient::new_standalone();
    /// let view = client.render_view();
    /// // No such method — a `RenderView` cannot name or reach `SpatialSim`.
    /// let _sim = view.spatial();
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
        &mut SpatialSim,
    ) {
        (
            &mut self.host,
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
        )
    }

    /// Decomposes into the three owned sub-pieces. Used by the
    /// concurrent wrapper's `from_inner` to project them into separate
    /// locks. Pair with [`Self::from_parts`].
    #[doc(hidden)]
    pub fn into_parts(self) -> (factory_core::SimHost, SimState, ClientServices, SpatialSim) {
        (self.host, self.sim_state, self.services, self.spatial)
    }

    /// Reverse of [`Self::into_parts`]. Used by the concurrent wrapper's
    /// `into_inner` to reassemble after dropping the locks.
    #[doc(hidden)]
    pub fn from_parts(
        host: factory_core::SimHost,
        sim_state: SimState,
        services: ClientServices,
        spatial: SpatialSim,
    ) -> Self {
        Self {
            host,
            sim_state,
            services,
            spatial,
        }
    }

    /// Phase 1 (sim advance): drain mutations scheduled at the next tick
    /// boundary, run `CompositionDriver::run`, and return per-tick wire outputs.
    /// Touches [`ClientServices`] only conditionally — when a
    /// `UniverseOp::RemoveWorld` applies, the universe-mutation pump
    /// runs `on_world_removed_inner` to scrub the removed world's
    /// services entries in lockstep with the apply.
    /// Render-cache sync still rides on
    /// [`Self::sync_render_caches`] afterwards to push segment-level
    /// dirty bitmap state into the render caches — the universe-op
    /// scrub doesn't replace that pass.
    pub fn tick_sim(&mut self) -> Vec<ClientOutput> {
        let mut addons = ClientAddons::new(&mut self.spatial);
        tick_sim_inner(
            &mut self.host,
            &mut self.sim_state,
            &mut self.services,
            &mut addons,
        )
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
        sync_render_caches_inner(
            &self.host,
            &mut self.sim_state,
            &mut self.services,
            &self.spatial,
        );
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
        let awaiting_resync = self.sim_state.awaiting_resync;
        let core = self.host.universe_mut().world_mut(id)?;
        Some(ClientWorldMut::new(
            core,
            &mut self.services,
            &mut self.sim_state.requests,
            &mut self.spatial,
            awaiting_resync,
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
            &self.spatial,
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

    /// Returns a reference to the paired spatial/drone driver.
    /// Parallel to [`Self::universe`]. Combined determinism hash is
    /// `self.spatial().state_hash(self.universe())`.
    ///
    /// **Renderers should prefer [`Self::render_view`].** Drawing drone
    /// flights (and stations, etc.) through the render projection reads the
    /// services caches only — under the concurrent wrapper that avoids
    /// contending with `tick_sim` on the sim lock. This raw accessor is the
    /// escape hatch for non-render uses (tests, tooling, mutation-side
    /// passthroughs).
    pub fn spatial(&self) -> &SpatialSim {
        &self.spatial
    }

    /// Mutable view of the paired spatial/drone driver.
    pub fn spatial_mut(&mut self) -> &mut SpatialSim {
        &mut self.spatial
    }

    /// Disjoint `(&Universe, &mut SpatialSim)` split for paired ops
    /// needing both at once (e.g.
    /// [`SpatialSim::apply_spatial_world_bundle`]). `host` and
    /// `spatial` are distinct fields ⇒ borrow-safe (the standard
    /// disjoint-field-borrow accessor).
    pub fn universe_and_spatial_mut(&mut self) -> (&Universe, &mut SpatialSim) {
        (self.host.universe(), &mut self.spatial)
    }

    /// Test-only accessor: returns the
    /// per-subsystem request bookkeeping (pending requests, scheduled
    /// queues for every wire family, request_to_handle map). Exposed
    /// for integration tests that need to inspect post-apply state
    /// without going through the full WorldMutator surface.
    #[doc(hidden)]
    pub fn requests_for_test(&self) -> &crate::world_mutations::ClientRequestBookkeeping {
        &self.sim_state.requests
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
    ///
    /// **Boot-fixture API.** This mutates only the *local* mirror. Calling it
    /// mid-session desyncs this client from the authoritative server — the
    /// value never rode the wire. Mid-session config changes are
    /// server-driven via `UniverseOp::SetStackSizeConfig`; the
    /// wire apply updates this mirror in lockstep. Use this setter only at
    /// boot, before connecting.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.host.universe_mut().set_stack_size_config(config);
    }

    /// Registers a new slot limit config and returns its ID.
    ///
    /// **Boot-fixture API.** This mutates only the *local* mirror. Calling it
    /// mid-session desyncs this client from the authoritative server.
    /// Mid-session registry growth is server-driven via
    /// `UniverseOp::AddSlotLimitConfig`. Use this setter only at
    /// boot, before connecting.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.host.universe_mut().add_slot_limit_config(config)
    }

    /// Returns a copy of the slot limit config for the given ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<SlotLimitConfig> {
        self.host.universe().slot_limit_config(id).cloned()
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    ///
    /// **Boot-fixture API.** This mutates only the *local* mirror. Calling it
    /// mid-session desyncs this client from the authoritative server — the
    /// value never rode the wire. Mid-session config changes are
    /// server-driven via `UniverseOp::SetSlotLimitConfig` (raise-only in v1;
    ///); the wire apply updates this mirror in lockstep. Use this
    /// setter only at boot, before connecting.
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

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ClientInput) -> Vec<ClientOutput> {
        // While AwaitingResync, state-mutating ClientInputs
        // are buffered for FIFO drain on `ReceiveResyncComplete`.
        // Resync-bundle inputs and pure-rejection inputs bypass and
        // apply immediately. See `is_bufferable_during_resync`.
        if self.sim_state.awaiting_resync && is_bufferable_during_resync(&input) {
            self.sim_state.buffered_inputs.push_back(input);
            return vec![];
        }
        match input {
            ClientInput::ReceiveWelcome {
                assigned_worlds,
                initial_tick: _, // TODO(netcode): Use initial_tick to sync universe tick counter on mid-session join
            } => self.handle_welcome(assigned_worlds),
            ClientInput::ReceiveTick {
                tick: _,
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums,
            } => self.handle_tick(
                segment_mutations_applied,
                world_mutations_applied,
                world_checksums,
            ),
            ClientInput::ReceiveAddonTick { tag, payload } => self.apply_addon_tick(tag, &payload),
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
            ClientInput::ReceiveAddonScheduled { tag, payload } => {
                self.apply_addon_scheduled(tag, &payload)
            }
            ClientInput::ReceiveAddonMutationRejected { tag, payload } => {
                self.apply_addon_mutation_rejected(tag, &payload)
            }
            ClientInput::ReceiveUniverseMutationScheduled(scheduled) => {
                let current_tick = self.current_tick();
                handle_universe_mutation_scheduled_inner(
                    &mut self.sim_state,
                    scheduled,
                    current_tick,
                )
            }
            ClientInput::ReceiveUniverseMutationApplied(applied) => {
                handle_universe_mutation_applied_inner(&mut self.sim_state, applied)
            }
            ClientInput::ReceiveCancelled(msg) => self.handle_cancelled(msg),
            ClientInput::ReceiveUniverseContext { context } => {
                self.handle_universe_context(*context)
            }
            ClientInput::ReceiveAddonUniverseContext { tag, payload } => {
                self.apply_addon_universe_context(tag, &payload)
            }
            ClientInput::ReceiveWorldSubscribed(ack) => {
                handle_world_subscribed_inner(self.host.universe_mut(), &mut self.sim_state, ack)
            }
            ClientInput::ReceiveSubscribeRejected(rej) => {
                handle_subscribe_rejected_inner(&mut self.sim_state, rej)
            }
            ClientInput::ReceiveWorldUnsubscribed(ack) => handle_world_unsubscribed_inner(
                self.host.universe_mut(),
                &mut self.sim_state,
                &mut self.services,
                &mut self.spatial,
                ack,
            ),
            ClientInput::ReceiveAddonWorldSnapshot {
                tag,
                world,
                payload,
            } => self.stash_addon_world_snapshot(tag, world, &payload),
            ClientInput::ReceiveWorldSnapshot { bundle } => {
                self.handle_world_snapshot_bundle(*bundle)
            }
            ClientInput::ReceiveResyncComplete {
                at_tick,
                worlds: _,
                assigned_worlds,
                kind,
            } => self.handle_resync_complete(at_tick, assigned_worlds, kind),
            ClientInput::Disconnected => handle_disconnected_inner(&mut self.sim_state),
        }
    }

    fn handle_world_snapshot_bundle(
        &mut self,
        bundle: factory_protocol::WorldSnapshotBundle,
    ) -> Vec<ClientOutput> {
        handle_world_snapshot_bundle_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
            bundle,
        )
    }

    fn handle_resync_complete(
        &mut self,
        at_tick: Ticks,
        assigned_worlds: Vec<WorldId>,
        kind: factory_protocol::ResyncKind,
    ) -> Vec<ClientOutput> {
        // The resync-completion body is shared with the concurrent wrapper's
        // `ReceiveResyncComplete` arm (see [`concurrent`]) via two `_inner`
        // free functions: the pre-drain phase (universe-tier reconcile + the
        // `Full` completion prepend + taking the buffered inputs) and the
        // post-drain phase (defensive deferred-bundle install + ghost-index
        // rebuild + the zero-bundle completion fallback). Only the
        // buffered-input replay loop between them stays here — it re-enters
        // `self.process`, whose lock cadence differs on the concurrent wrapper,
        // so it cannot be lifted into a shared body.
        let (mut outputs, buffered) = handle_resync_complete_pre_drain_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            at_tick,
            assigned_worlds,
            kind,
        );
        for input in buffered {
            if is_stale_buffered_input(&input, at_tick, kind) {
                continue;
            }
            outputs.extend(self.process(input));
        }
        outputs.extend(handle_resync_complete_post_drain_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
            at_tick,
        ));
        outputs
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
    //
    // Foot-gun: every mutator below writes ONLY this client's
    // local mirror — no wire round-trip. They are boot-fixture / test
    // conveniences. Calling one mid-session on a networked client desyncs
    // the mirror silently and PERMANENTLY: drone-network / registry state
    // is in no per-world hash, so no checksum ever trips and no resync
    // heals it, and every later server-minted id lands shifted on this
    // mirror. Mid-session changes are server-origin `SpatialUniverseOp`s.

    /// Adds a drone network **to the local mirror only** and returns its ID.
    ///
    /// **Foot-gun:** boot / single-player fixture only — see the
    /// section note above. The mid-session path is the server-origin
    /// `SpatialUniverseOp::AddDroneNetwork`.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        self.spatial.add_drone_network()
    }

    /// Registers a transport cost config **on the local mirror only** and
    /// returns its ID.
    ///
    /// **Foot-gun:** boot / single-player fixture only — see the
    /// section note above. The mid-session path is the server-origin
    /// `SpatialUniverseOp::AddTransportCostConfig`.
    pub fn add_transport_cost_config(
        &mut self,
        config: factory_drone::TransportCostConfig,
    ) -> TransportCostConfigId {
        self.spatial.add_transport_cost_config(config)
    }

    /// Replaces the transport cost config at the given ID **on the local
    /// mirror only**.
    ///
    /// All networks sharing this config ID see the change immediately.
    /// Returns `true` if the ID was valid.
    ///
    /// **Foot-gun:** boot / single-player fixture only — see the
    /// section note above. The mid-session path is the server-origin
    /// `SpatialUniverseOp::SetTransportCostConfig` (the research-driven
    /// config-progression path).
    pub fn set_transport_cost_config(
        &mut self,
        id: TransportCostConfigId,
        config: factory_drone::TransportCostConfig,
    ) -> bool {
        self.spatial.set_transport_cost_config(id, config)
    }

    /// Sets the transport cost config ID for a drone network **on the local
    /// mirror only**.
    ///
    /// Switches which config the network uses for cost calculations.
    ///
    /// **Foot-gun:** boot / single-player fixture only — see the
    /// section note above. The mid-session path is the server-origin
    /// `SpatialUniverseOp::SetDroneNetworkTransportCostConfig`.
    pub fn set_drone_network_transport_cost_config(
        &mut self,
        network_id: DroneNetworkId,
        config_id: TransportCostConfigId,
    ) {
        self.spatial
            .set_drone_network_transport_cost_config(network_id, config_id)
    }

    /// Adds a drone network with a specific transport cost config **to the
    /// local mirror only**.
    ///
    /// **Foot-gun:** boot / single-player fixture only — see the
    /// section note above. The mid-session path is the server-origin
    /// `SpatialUniverseOp::AddDroneNetwork`.
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        self.spatial
            .add_drone_network_with_config(transport_cost_config_id)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.spatial.drone_network_count()
    }

    // === Private Implementation ===

    fn handle_segment_mutation_scheduled(
        &mut self,
        scheduled: SegmentMutationScheduled,
    ) -> Vec<ClientOutput> {
        let current_tick = self.current_tick();
        let registries = self.services.split_overlay_and_pending_mut();
        handle_segment_mutation_scheduled_inner(
            &mut self.sim_state,
            registries,
            scheduled,
            current_tick,
        )
    }

    fn handle_segment_mutation_rejected(
        &mut self,
        rejected: SegmentMutationRejected,
    ) -> Vec<ClientOutput> {
        let registries = self.services.split_overlay_and_pending_mut();
        handle_segment_mutation_rejected_inner(&mut self.sim_state, registries, rejected)
    }

    fn handle_world_mutation_scheduled(
        &mut self,
        scheduled: WorldMutationScheduled,
    ) -> Vec<ClientOutput> {
        let current_tick = self.current_tick();
        handle_world_mutation_scheduled_inner(&mut self.sim_state, scheduled, current_tick)
    }

    // -- Generic addon wire-frame decode/route (the client thin layer).
    // Each `apply_addon_*` decodes the generic `(tag, payload)` frame by
    // `tag` and delegates to the typed `handle_spatial_*` path below. At N=1
    // only the spatial addon (tag 0) is registered; a malformed payload or an
    // unregistered tag is dropped (logged) rather than crashing the client.
    // The `process` dispatch routes to these and never names the addon's wire
    // types — the analog of `ServerAddons`'s produce methods.

    fn apply_addon_tick(&mut self, tag: AddonTag, payload: &[u8]) -> Vec<ClientOutput> {
        if tag != SPATIAL_ADDON_TAG {
            warn!("dropping addon tick frame for unregistered tag {tag:?}");
            return vec![];
        }
        match decode_addon_frame::<SpatialTick>(payload) {
            Ok(spatial) => self.handle_spatial_tick(spatial),
            Err(e) => {
                warn!("dropping malformed spatial addon tick frame: {e}");
                vec![]
            }
        }
    }

    fn apply_addon_scheduled(&mut self, tag: AddonTag, payload: &[u8]) -> Vec<ClientOutput> {
        if tag != SPATIAL_ADDON_TAG {
            warn!("dropping addon scheduled frame for unregistered tag {tag:?}");
            return vec![];
        }
        match decode_addon_frame::<factory_drone::mutation::SpatialAddonScheduled>(payload) {
            Ok(factory_drone::mutation::SpatialAddonScheduled::Segment(scheduled)) => {
                self.handle_spatial_segment_mutation_scheduled(scheduled)
            }
            Ok(factory_drone::mutation::SpatialAddonScheduled::Ghost(scheduled)) => {
                self.handle_ghost_mutation_scheduled(scheduled)
            }
            Ok(factory_drone::mutation::SpatialAddonScheduled::Universe(scheduled)) => {
                self.handle_spatial_universe_mutation_scheduled(scheduled)
            }
            Err(e) => {
                warn!("dropping malformed spatial addon scheduled frame: {e}");
                vec![]
            }
        }
    }

    fn apply_addon_mutation_rejected(
        &mut self,
        tag: AddonTag,
        payload: &[u8],
    ) -> Vec<ClientOutput> {
        if tag != SPATIAL_ADDON_TAG {
            warn!("dropping addon reject frame for unregistered tag {tag:?}");
            return vec![];
        }
        match decode_addon_frame::<factory_drone::mutation::SpatialAddonRejected>(payload) {
            Ok(factory_drone::mutation::SpatialAddonRejected::Segment(rejected)) => {
                self.handle_spatial_mutation_rejected(rejected)
            }
            Ok(factory_drone::mutation::SpatialAddonRejected::Ghost(rejected)) => {
                self.handle_ghost_mutation_rejected(rejected)
            }
            Err(e) => {
                warn!("dropping malformed spatial addon reject frame: {e}");
                vec![]
            }
        }
    }

    fn apply_addon_universe_context(&mut self, tag: AddonTag, payload: &[u8]) -> Vec<ClientOutput> {
        if tag != SPATIAL_ADDON_TAG {
            warn!("dropping addon universe-context frame for unregistered tag {tag:?}");
            return vec![];
        }
        match decode_addon_frame::<SpatialUniverseContext>(payload) {
            Ok(spatial) => self.handle_spatial_universe_context(spatial),
            Err(e) => {
                warn!("dropping malformed spatial addon universe-context frame: {e}");
                vec![]
            }
        }
    }

    /// Stash the decoded per-world addon bundle; the paired
    /// `ReceiveWorldSnapshot` (the very next world bundle — the server emits
    /// addon-then-core) is the trigger that pops it and runs the
    /// defer-or-apply decision on the pair. At N=1 the typed
    /// `pending_spatial_world_bundles` map IS the per-`(world, tag)` stash
    /// for the single registered addon; #188 generalizes it to N addons.
    fn stash_addon_world_snapshot(
        &mut self,
        tag: AddonTag,
        world: WorldId,
        payload: &[u8],
    ) -> Vec<ClientOutput> {
        if tag != SPATIAL_ADDON_TAG {
            warn!("dropping addon world-snapshot frame for unregistered tag {tag:?}");
            return vec![];
        }
        match decode_addon_frame::<SpatialWorldBundle>(payload) {
            Ok(bundle) => {
                debug_assert_eq!(
                    bundle.world_id, world,
                    "addon world-snapshot frame's wire `world` must match the encoded bundle"
                );
                self.sim_state
                    .pending_spatial_world_bundles
                    .insert(world, bundle);
                vec![]
            }
            Err(e) => {
                warn!("dropping malformed spatial addon world-snapshot frame: {e}");
                vec![]
            }
        }
    }

    fn handle_spatial_segment_mutation_scheduled(
        &mut self,
        scheduled: factory_drone::mutation::SpatialSegmentMutationScheduled,
    ) -> Vec<ClientOutput> {
        let current_tick = self.current_tick();
        handle_spatial_segment_mutation_scheduled_inner(
            &mut self.sim_state,
            scheduled,
            current_tick,
        )
    }

    fn handle_spatial_mutation_rejected(
        &mut self,
        rejected: factory_drone::mutation::SpatialSegmentMutationRejected,
    ) -> Vec<ClientOutput> {
        handle_spatial_mutation_rejected_inner(&mut self.sim_state, rejected)
    }

    fn handle_spatial_universe_mutation_scheduled(
        &mut self,
        scheduled: factory_drone::mutation::SpatialUniverseMutationScheduled,
    ) -> Vec<ClientOutput> {
        let current_tick = self.current_tick();
        handle_spatial_universe_mutation_scheduled_inner(
            &mut self.sim_state,
            scheduled,
            current_tick,
        )
    }

    fn handle_ghost_mutation_scheduled(
        &mut self,
        scheduled: factory_drone::mutation::GhostMutationScheduled,
    ) -> Vec<ClientOutput> {
        // Disjoint field borrows: `services` (registries) vs `sim_state`.
        let current_tick = self.current_tick();
        let registries = self.services.split_overlay_and_pending_mut();
        handle_ghost_mutation_scheduled_inner(
            &mut self.sim_state,
            registries,
            scheduled,
            current_tick,
        )
    }

    fn handle_ghost_mutation_rejected(
        &mut self,
        rejected: factory_drone::mutation::GhostMutationRejected,
    ) -> Vec<ClientOutput> {
        let registries = self.services.split_overlay_and_pending_mut();
        handle_ghost_mutation_rejected_inner(&mut self.sim_state, registries, rejected)
    }

    fn handle_cancelled(&mut self, msg: Cancelled) -> Vec<ClientOutput> {
        let registries = self.services.split_overlay_and_pending_mut();
        handle_cancelled_inner(&mut self.sim_state, registries, msg)
    }

    fn handle_world_mutation_rejected(
        &mut self,
        rejected: WorldMutationRejected,
    ) -> Vec<ClientOutput> {
        handle_world_mutation_rejected_inner(&mut self.sim_state, rejected)
    }

    fn handle_welcome(&mut self, assigned_worlds: Vec<WorldId>) -> Vec<ClientOutput> {
        handle_welcome_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            assigned_worlds,
        )
    }

    fn handle_universe_context(&mut self, context: UniverseContext) -> Vec<ClientOutput> {
        handle_universe_context_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
            context,
        )
    }

    /// Applies the drone/spatial
    /// universe-tier sibling and mirrors the two client-only fields
    /// (`assigned_worlds`, `last_drone_apply_tick`) that live on
    /// `SpatialUniverseContext`.
    fn handle_spatial_universe_context(
        &mut self,
        spatial: SpatialUniverseContext,
    ) -> Vec<ClientOutput> {
        handle_spatial_universe_context_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            &mut self.spatial,
            spatial,
        )
    }

    /// Receives the per-tick drone/spatial
    /// sibling. The server emits `ReceiveAddonTick` **immediately
    /// before** the paired `ReceiveTick` (same `tick`).
    ///
    /// This performs only the bundle-level replay guard +
    /// cursor advance and **stashes** the validated bundle on
    /// `sim_state.pending_drone_ingest`; the actual ingest (enqueue
    /// flight events / queue cancellations) is deferred to the paired
    /// `ReceiveTick`'s [`tick_sim_inner`], which runs it **after** the
    /// tick's mutation-apply families so the flight-commit energy
    /// reservation + the station-generation ABA stamps read post-mutation state —
    /// symmetric with the server's `enqueue_outputs`. Mirrors
    /// `handle_tick`'s `ClientState::Running` guard so a bundle is
    /// stashed iff a paired sim tick would run (and therefore consume
    /// it).
    fn handle_spatial_tick(&mut self, spatial: SpatialTick) -> Vec<ClientOutput> {
        if !matches!(self.sim_state.state, ClientState::Running) {
            return vec![];
        }
        // Guard + cursor + stash only (drone outputs AND the capacity
        // carrier, under one replay gate). The ingest is deferred to the paired
        // `ReceiveTick`'s `tick_sim_inner` (post-mutation).
        apply_drone_outputs(
            &mut self.sim_state,
            spatial.tick,
            spatial.drone_outputs,
            spatial.capacity_updates,
            spatial.evicted_suppliers,
            spatial.construction_events,
            spatial.cargo_dropped,
        );
        // Stash the per-world SPATIAL checksums
        // for the post-sync desync-detection loop to fold in alongside
        // the core `world_checksums` plumbed through `handle_tick` from
        // `ReceiveTick`. Always-stash (even empty Arc on off-cadence
        // ticks) so a previous tick's value doesn't leak forward.
        self.sim_state.pending_spatial_world_checksums =
            Arc::clone(&spatial.spatial_world_checksums);
        // Surface the server's authoritative
        // spatial-segment apply results. The client's local
        // `apply_scheduled_spatial_mutations_impl` (in `tick_sim`)
        // already applied the same operations to the same state via
        // the same `apply_wire_spatial_segment_batch`; this stream
        // exists so the embedder can ack originating requests and
        // observe per-op failure info. Mirror the `SegmentMutationApplied`
        // shape — drop into `request_to_handle` if it was ours,
        // surface a `SpatialMutationApplied` output for the embedder.
        let mut outputs: Vec<ClientOutput> = Vec::new();
        for applied in spatial.spatial_segment_mutations_applied.iter() {
            // Ack OUR request only — guard by handle. `request_id` is
            // client-local and collides across originators (world
            // recipients see other clients' spatial applies, and
            // server-origin applies carry `request_id` 0, which would
            // otherwise evict this client's own request-0 mapping). The
            // handle is server-allocated and globally unique. Mirrors the
            // ghost drain below.
            if self
                .sim_state
                .requests
                .request_to_handle
                .get(&applied.request_id)
                == Some(&applied.handle)
            {
                self.sim_state
                    .requests
                    .request_to_handle
                    .remove(&applied.request_id);
            }
            outputs.push(ClientOutput::SpatialMutationApplied(Box::new(
                applied.clone(),
            )));
        }
        // Surface client-origin ghost applies + tear down the
        // eager `pending_ghost_constructions` placeholder. The client's
        // local `apply_scheduled_ghost_mutations_impl` (in `tick_sim`)
        // already applied the same ops to the same spatial state via the
        // same `apply_wire_ghost_batch`; this authoritative stream acks the
        // originating request, surfaces per-op failures, and drops the
        // placeholder at the SAME tick the real ghost row appears (no flicker).
        // Reset the per-tick id_mappings drift-check stash. The authoritative
        // results arrive here (`ReceiveAddonTick`), but the client's local ghost
        // apply — which populates `requests.ghost_handle_mappings` — doesn't run
        // until the paired `ReceiveTick`'s sim phase, so the actual comparison is
        // deferred to `handle_tick_post_sync_phase_inner` (after that apply).
        self.sim_state.pending_ghost_mapping_crosscheck.clear();
        for applied in spatial.ghost_mutations_applied.iter() {
            // Ack OUR request only — guard by handle (request_id is client-local
            // and collides across originators; world recipients see other
            // clients' ghost applies too). See `apply_scheduled_ghost_mutations_impl`.
            if self
                .sim_state
                .requests
                .request_to_handle
                .get(&applied.request_id)
                == Some(&applied.handle)
            {
                self.sim_state
                    .requests
                    .request_to_handle
                    .remove(&applied.request_id);
            }
            // Drop the eager placeholder by the server-allocated **handle**
            // (not request_id — request_id is client-local and collides
            // across originators; the handle is globally unique and bound by
            // apply time via the scheduled-broadcast rebind). Disjoint field
            // borrows (`services` vs `sim_state`), separate statements.
            self.services
                .split_overlay_and_pending_mut()
                .pending_ghost_constructions
                .drop_by_handle(applied.handle);
            // Stash the authoritative (handle, id_mappings) for the post-apply
            // drift check; compared against the local
            // `requests.ghost_handle_mappings` in
            // `handle_tick_post_sync_phase_inner`.
            self.sim_state
                .pending_ghost_mapping_crosscheck
                .push((applied.handle, applied.id_mappings.clone()));
            outputs.push(ClientOutput::GhostMutationApplied(Box::new(
                applied.clone(),
            )));
        }
        outputs
    }

    /// Submits a world-subscribe request to the server. Allocates a
    /// fresh [`ClientRequestId`] and emits the wire payload as
    /// [`ClientOutput::SendSubscribeWorld`]; returns the request id so
    /// the caller can correlate with the eventual
    /// [`ClientInput::ReceiveWorldSubscribed`] /
    /// [`ClientInput::ReceiveSubscribeRejected`].
    ///
    /// Returns [`SubscribeError::AwaitingResync`] if the
    /// client is currently in `AwaitingResync`. The server-side gate
    /// covers the bypass path with the same rejection.
    pub fn subscribe_world(
        &mut self,
        world_id: WorldId,
    ) -> Result<(ClientRequestId, Vec<ClientOutput>), SubscribeError> {
        if self.sim_state.awaiting_resync {
            return Err(SubscribeError::AwaitingResync);
        }
        let request_id = self.sim_state.alloc_client_request_id();
        let request = SubscribeWorld {
            request_id,
            world_id,
        };
        Ok((request_id, vec![ClientOutput::SendSubscribeWorld(request)]))
    }

    /// Sibling of [`Self::subscribe_world`] for unsubscribing. Returns
    /// the [`ClientRequestId`] for correlation with the eventual
    /// [`ClientInput::ReceiveWorldUnsubscribed`].
    ///
    /// Returns [`SubscribeError::AwaitingResync`] while the
    /// client is in AwaitingResync; the resync bundle reconciles
    /// `assigned_worlds` authoritatively so submitting mid-resync
    /// would race the install.
    pub fn unsubscribe_world(
        &mut self,
        world_id: WorldId,
    ) -> Result<(ClientRequestId, Vec<ClientOutput>), SubscribeError> {
        if self.sim_state.awaiting_resync {
            return Err(SubscribeError::AwaitingResync);
        }
        let request_id = self.sim_state.alloc_client_request_id();
        let request = UnsubscribeWorld {
            request_id,
            world_id,
        };
        Ok((
            request_id,
            vec![ClientOutput::SendUnsubscribeWorld(request)],
        ))
    }

    fn handle_tick(
        &mut self,
        segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
        world_mutations_applied: Arc<[AppliedWorldMutation]>,
        world_checksums: Arc<[(WorldId, u64)]>,
    ) -> Vec<ClientOutput> {
        if !matches!(self.sim_state.state, ClientState::Running) {
            return vec![];
        }

        // The drone outputs for this tick
        // were already ingested by the paired `ReceiveAddonTick`
        // (emitted immediately before this `ReceiveTick`); the sim
        // phase just advances the universe over the already-queued
        // events. `ReceiveTick.tick` is not read by the client —
        // the replay-rejection cursor is `SpatialTick.tick`
        // (same value), consumed by `apply_drone_outputs`.
        let mut outputs = handle_tick_sim_phase_inner(
            &mut self.host,
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
        );
        // Subscribe-driven resync defers a bundle until its
        // `at_tick` matches the universe cursor. Drain after every
        // sim-phase advance so deferred bundles install on the same
        // tick they would have on the server.
        outputs.extend(apply_deferred_world_bundles_inner(
            self.host.universe_mut(),
            &mut self.sim_state,
            &mut self.services,
            &mut self.spatial,
        ));
        sync_render_caches_inner(
            &self.host,
            &mut self.sim_state,
            &mut self.services,
            &self.spatial,
        );
        let registries = self.services.split_overlay_and_pending_mut();
        outputs.extend(handle_tick_post_sync_phase_inner(
            &self.host,
            &mut self.sim_state,
            registries,
            segment_mutations_applied,
            world_mutations_applied,
            world_checksums,
            &mut self.spatial,
        ));
        // Late-publish: the post-sync phase can mutate the sim half (the
        // born-config `Add` handle-match ghost teardown, `remove_ghost`),
        // whose same-tick coincidence with the real entity's cache
        // appearance is a load-bearing no-flicker contract. Re-run the
        // generation-gated publish so the projection reflects that teardown
        // in the SAME `&mut self` window as the cache sync — no reader can
        // interleave. Generation-gated ⇒ free on the ticks where post-sync
        // touched no addon registry (i.e. every tick without a born-config
        // ghost teardown). Do NOT reorder post-sync before sync (the overlay's
        // drop-after-cache-sync timing is load-bearing the other way).
        self.services.publish_spatial_render(&self.spatial);
        outputs
    }
}

impl Default for NetworkedClient {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> ClientView<'a> {
    /// Constructs a `ClientView` from disjoint `&mut Universe`,
    /// `&mut ClientServices`, and `&mut SpatialSim` borrows.
    pub fn new(
        universe: &'a mut Universe,
        services: &'a mut ClientServices,
        spatial: &'a mut SpatialSim,
    ) -> Self {
        Self {
            universe,
            services,
            spatial,
        }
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
        let result = self
            .spatial
            .commit_segment_batch_paired(self.universe, segment_id, batch);
        self.pump_cache_for_commit(segment_id, &result);
        result
    }

    /// Post-commit cache pump for [`Self::commit_segment_batch`]. Walks
    /// the segment's `CacheTracking` bitmaps so any dirty / removed /
    /// buffer-IDs-changed signals from the just-applied commit propagate
    /// same-frame. No-op if `commit_segment_batch` short-circuited
    /// (returned `None`).
    fn pump_cache_for_commit(
        &mut self,
        segment_id: SegmentId,
        result: &Option<Result<CommitResult, CommitFailures>>,
    ) {
        if result.is_some() {
            mutation_pump::apply_commit_cache_effects_impl(
                self.universe,
                self.spatial,
                self.services,
                segment_id,
            );
        }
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
    services: &mut crate::services::ClientServices,
    addons: &mut ClientAddons,
) -> Vec<ClientOutput> {
    if !matches!(sim_state.state, ClientState::Running) {
        return vec![];
    }

    // Drain cancellations whose `cancel_at_tick` matches
    // the upcoming apply tick. Removes the matching handle from
    // every scheduled queue *before* the mutation drains run so
    // cancelled entries never apply. The drained (handle, reason)
    // pairs land on `sim_state.drained_cancellations_this_tick` for
    // the post-sync phase to surface as `ClientOutput::Cancelled`.
    let apply_tick = host.universe().current_tick() + 1;
    sim_state.drained_cancellations_this_tick =
        drain_pending_cancellations_sim_inner(sim_state, apply_tick);

    // Universe-tier ops apply first so segment / world
    // apply and `CompositionDriver::run` observe the post-universe state.
    // Mirrors the server's ordering in `execute_tick_impl`.
    // Services are threaded through so a
    // `UniverseOp::RemoveWorld` apply can scrub its own client-side
    // bookkeeping in the same call (overlay / pending constructions /
    // per-segment caches).
    mutation_pump::apply_scheduled_universe_mutations_impl(
        host.universe_mut(),
        sim_state,
        services,
        addons.spatial_mut(),
    );
    // Spatial-tier universe-scoped ops apply immediately after the
    // core universe tier, before Segment — the pinned order Universe →
    // SpatialUniverse → Segment → SpatialSegment → Ghost → PowerTopology,
    // matching the server's `execute_tick_impl` exactly (load-bearing for
    // lockstep determinism — both sides drain identical entries in the identical
    // order at the identical tick via the same `apply_spatial_universe_op`).
    mutation_pump::apply_scheduled_spatial_universe_mutations_impl(
        host.universe_mut(),
        addons.spatial_mut(),
        &mut sim_state.requests.scheduled_spatial_universe,
    );
    mutation_pump::apply_scheduled_mutations_impl(
        host.universe_mut(),
        addons.spatial_mut(),
        &mut sim_state.requests.scheduled_mutations,
        &mut sim_state.requests.handle_mappings,
        &mut sim_state.requests.handle_mapping_apply_ticks,
        &mut sim_state.requests.request_to_handle,
    );
    // Spatial-segment ops apply in the same
    // pre-tick slot. Order mirrors the server's `execute_tick_impl`
    // exactly: Universe → Segment → SpatialSegment → PowerTopology
    // (load-bearing for lockstep determinism — both sides must drain
    // identical entries in the identical order at the identical tick).
    mutation_pump::apply_scheduled_spatial_mutations_impl(
        host.universe_mut(),
        addons.spatial_mut(),
        &mut sim_state.requests.scheduled_spatial,
        &mut sim_state.requests.request_to_handle,
    );
    // Client-originated ghost mutations apply in the same
    // pre-tick slot, IMMEDIATELY after SpatialSegment and before
    // PowerTopology. Order mirrors the server's `execute_tick_impl`
    // exactly: Universe → Segment → SpatialSegment → Ghost →
    // PowerTopology (load-bearing for lockstep determinism — both sides
    // must drain identical entries in the identical order at the
    // identical tick, via the same `apply_wire_ghost_batch`).
    mutation_pump::apply_scheduled_ghost_mutations_impl(
        host.universe_mut(),
        addons.spatial_mut(),
        &mut sim_state.requests.scheduled_ghost,
        &mut sim_state.requests.request_to_handle,
        &mut sim_state.requests.ghost_handle_mappings,
        &mut sim_state.requests.ghost_handle_mapping_apply_ticks,
    );
    // Power-topology ops apply in the same pre-tick slot as segment
    // mutations. Segment mutations first so connect/disconnect ops
    // can see factories that a segment mutation just added (the
    // reverse order produces stale-ref warnings).
    mutation_pump::apply_scheduled_power_topology_impl(
        host.universe_mut(),
        &mut sim_state.requests.scheduled_power_topology,
        &mut sim_state.requests.handle_mappings,
        &mut sim_state.requests.handle_mapping_apply_ticks,
        &mut sim_state.requests.request_to_handle,
    );

    // Ingest the stashed drone/spatial bundle NOW — after the
    // four mutation-apply families above and before `spatial.tick`. This
    // ordering is the keystone: the flight-commit energy reservation +
    // station-generation ABA stamps inside `enqueue_flight_events`
    // read post-mutation universe state, symmetric with the server's
    // `enqueue_outputs` (which runs after `execute_tick_impl`'s mutation
    // apply). `current_tick` is unchanged from the `ReceiveAddonTick`
    // stash site (no `advance_tick` runs between), so the past-tick
    // guard / enqueue ticks / same-tick drain semantics match an
    // inline ingest — only the *state* the ingest reads is
    // post-mutation. Always `None` for server-mode
    // (listen-host) sims, which never stash — `drone_outputs` are not
    // re-ingested there (single authoritative `SpatialSim`).
    if let Some((server_tick, outputs)) = sim_state.pending_drone_ingest.take() {
        ingest_drone_outputs(host.universe(), addons.spatial_mut(), server_tick, outputs);
    }
    // Hand the stashed wire capacity to the SpatialSim so the
    // paired `tick()`'s `sync_capacity_and_swap` merges it (`local ⧺ wire`)
    // into the per-segment per-network supplier sub-caches. Same post-mutation
    // consume point + same `current_tick` as the drone ingest above; `None`
    // for server-mode sims.
    if let Some((_server_tick, capacity_updates)) = sim_state.pending_capacity_updates.take() {
        addons
            .spatial_mut()
            .ingest_wire_capacity(capacity_updates.to_vec());
    }
    // Hand the stashed removed-supplier set to the
    // SpatialSim so the paired `tick()`'s `pre_core` drops the carrier-fed
    // phantom BEFORE this tick's demand-gen (the server evicted it pre-gen at
    // mutation-apply). Same stash/consume pairing as the capacity carrier, one
    // phase earlier in the run; `None` for server-mode sims.
    if let Some((_server_tick, evicted_suppliers)) = sim_state.pending_supplier_evictions.take() {
        addons
            .spatial_mut()
            .ingest_wire_evictions(evicted_suppliers.to_vec());
    }

    // Sticky-recompile attempt pass — pinned identically to the server's
    // `execute_tick_impl`: after every scheduled mutation drain (the four
    // families above) and immediately before `CompositionDriver::run`. The
    // client-only addon ingests between (drone / capacity / evictions) touch
    // no core segment state, so the gate reads byte-identical post-drain state
    // on both peers. A successful attempt's `SegmentCompiled` is surfaced in
    // the drain below.
    host.universe_mut().attempt_sticky_recompiles();

    let world_run_span =
        tracing::info_span!("world_run", tick = host.universe().current_tick()).entered();
    // Drive the tick through the generic `CompositionDriver` over
    // the addon collection's tick-slice instead of the concrete
    // `SpatialSim::tick`, never naming `SpatialSim`. Byte-identical —
    // `SpatialSim::tick` is `run([self]); take_outputs()` internally. The
    // mirror client discards the outputs (it ingests drone state from the
    // wire pre-tick), but still drains `take_outputs` to clear the
    // non-projected scratch exactly as `tick()` did.
    factory_composition::CompositionDriver::run(host.universe_mut(), &mut addons.tick_slice());
    let _ = addons.spatial_mut().take_outputs();
    world_run_span.exit();

    // Apply the stashed ghost events AFTER the
    // mirror's `CompositionDriver::run` — its `pre_core` reconcile has created
    // the per-segment `segment_spatial` entry the row lands in, mirroring the
    // server's reconcile-then-place ordering (the decider also runs after
    // `pre_core`'s reconcile). The core never touches ghosts, so post-wave
    // application is byte-identical to the server's pre-wave decision at the
    // tick boundary the checksum reads. `GhostPlaced` pushes the identical row
    // + build-queue entry the server's decider produced (deterministic
    // free-list ⇒ same slot — debug-asserted); `GhostCommitting` records the
    // `add_handle → ghost` link for the later handle-match teardown. `None`
    // for server-mode (listen-host) sims, which decide placements locally.
    // Observational `GhostBuildFailed` notifications surfaced to the
    // embedder (no hashed effect — the ghost-drop is the unconditional handle-match
    // teardown).
    let mut build_failures: Vec<ClientOutput> = Vec::new();
    if let Some((_server_tick, events)) = sim_state.pending_construction_ingest.take() {
        let spatial = addons.spatial_mut();
        for event in events.iter() {
            match event {
                ConstructionEvent::GhostPlaced {
                    ghost_id,
                    world,
                    spec,
                    coords,
                    target_segment,
                } => {
                    spatial.mirror_apply_ghost_placed(
                        *ghost_id,
                        *world,
                        spec.as_ref().clone(),
                        *coords,
                        *target_segment,
                    );
                }
                ConstructionEvent::GhostDispatched {
                    ghost_id,
                    world,
                    flight,
                    origin: _,
                    reserved_energy,
                    dispatch_tick,
                    arrival_tick,
                    return_tick,
                    material_correlations,
                } => {
                    // Mirror the server's depot dispatch:
                    // push the identical `Outbound` flight (free-list lockstep ⇒
                    // same `FlightId`, cross-checked against `flight`) stamped
                    // with the wire `reserved_energy` (a partial mirror can't
                    // recompute it — the ghost's coords may be unheld), bump
                    // the depot pool's `in_flight`, drop the ghost from the
                    // build queue, and flip it `Intent → Construction {
                    // flight }` — the same replicated build-start transition
                    // the config-/cancel-lockout predicate reads. The client's
                    // `pre_core` `advance_construction_flights` (ungated) then
                    // advances this flight every tick, in lockstep with the
                    // server. `origin` is render-facing (the depot coords) —
                    // no sim-state use here.
                    spatial.mirror_apply_ghost_dispatched(
                        *ghost_id,
                        *world,
                        *flight,
                        *reserved_energy,
                        *dispatch_tick,
                        *arrival_tick,
                        *return_tick,
                    );
                    // The client half of the shared post-wave
                    // dispatch-material position (the server half is its
                    // `post_core` step): reserve each bill line + enqueue
                    // its pickup withdraw keyed `dispatch + 1`, advancing
                    // the hashed request-id counter in lockstep. The wire
                    // correlations are authoritative (asserted equal to the
                    // local allocation). An `Err` is the belt-race abort —
                    // recomputed here from the same replicated state the
                    // server aborted on (the ghost already fell back to
                    // `Intent` on both peers) — surfaced as the advisory.
                    if spatial.apply_dispatch_material_effects(
                        host.universe(),
                        *world,
                        *ghost_id,
                        *flight,
                        *dispatch_tick,
                        Some(material_correlations),
                    ) == factory_drone::DispatchMaterialOutcome::Aborted
                    {
                        build_failures.push(ClientOutput::ConstructionDispatchAborted {
                            ghost_id: *ghost_id,
                            world: *world,
                        });
                    }
                }
                ConstructionEvent::DispatchAborted {
                    ghost_id, world, ..
                } => {
                    // The replicated pickup-bounce abort: apply through the
                    // same path the server used at compose (flight →
                    // Returning at the wire tick, ghost → Intent + queue,
                    // debited lines' deposit-backs enqueued), then surface
                    // the embedder advisory.
                    spatial.apply_dispatch_aborted(host.universe(), event);
                    build_failures.push(ClientOutput::ConstructionDispatchAborted {
                        ghost_id: *ghost_id,
                        world: *world,
                    });
                }
                ConstructionEvent::GhostCommitting {
                    ghost_id,
                    add_handle,
                    add_apply_tick,
                } => {
                    // Mirror the server's `Construction → Building`
                    // transition (the same replicated-transition slot as
                    // `GhostDispatched`), carrying the `Add`'s `add_apply_tick` +
                    // `add_handle` onto the hashed row, and record the
                    // `add_handle → ghost` link for the later handle-match teardown.
                    spatial.mark_ghost_building(*ghost_id, *add_apply_tick, *add_handle);
                    sim_state.ghost_add_handles.insert(*add_handle, *ghost_id);
                }
                ConstructionEvent::GhostBuildFailed {
                    ghost_id, reason, ..
                } => {
                    // Observational only: no hashed effect. The ghost
                    // (for `AddFailed`) is dropped by the unconditional handle-match
                    // teardown elsewhere; this just notifies the embedder.
                    build_failures.push(ClientOutput::GhostBuildFailed {
                        ghost_id: *ghost_id,
                        reason: *reason,
                    });
                }
            }
        }
    }

    // Apply this tick's due construction power drains — the client half of
    // the both-peer synchronous arrival drain. The mirror's own ungated
    // `pre_core` flight advance composed these from replicated state (the
    // flight's stamped `reserved_energy` + the depot row); applying them here
    // — post-run, before the end-of-tick state — matches the server's
    // construction-bridge position, so the hashed buffer charge converges
    // with **no wire op**. The `drain_checked` generation gate makes a
    // removed/reused buffer slot a deterministic no-op on every peer. The
    // ledger settle is a mirror no-op (uniform embedder shape).
    {
        let spatial = addons.spatial_mut();
        let drains = spatial.take_due_construction_power_drains();
        if !drains.is_empty() {
            let universe = host.universe_mut();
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

    // Surface this tick's observational drop
    // notifications (PULL bounce / PUSH re-bounce) to the embedder. Purely
    // observational — the drop itself is deterministic by omission (the
    // redirect simply wasn't enqueued on any peer), so this only notifies.
    if let Some((_server_tick, drops)) = sim_state.pending_cargo_dropped.take() {
        for drop in drops.iter() {
            build_failures.push(ClientOutput::CargoDropped {
                correlation: drop.correlation,
                station: drop.station,
                item: drop.item,
                qty: drop.qty,
            });
        }
    }

    // Surface this tick's interpreted→compiled flips FIRST (before the
    // decompile drain self-cleans the shared index). NO WIRE: the mirror's own
    // core computed the same compiles (a replicated `CompileSegment` or the
    // deterministic sticky attempt pass), so this emits exactly what the server
    // observed. Covers both the mutation-time `UserRequested` compile and the
    // pre-`CompositionDriver::run` `StickyRecompile`; a zero-lifetime sticky
    // pair is already suppressed segment-side.
    for (segment_id, trigger) in host.universe_mut().drain_segment_compile_events() {
        build_failures.push(ClientOutput::SegmentCompiled {
            segment: segment_id,
            trigger,
        });
    }

    // Surface this tick's compiled→interpreted flips. NO WIRE: the
    // mirror's own core computed these decompiles deterministically (a
    // replicated compile trigger + deterministic runtime/mutation triggers),
    // so the centralized drain emits exactly what the server observed. The
    // log holds both this tick's mutation-time reasons (the coarse hook,
    // applied above before `CompositionDriver::run`) and its run-time reasons
    // (`run_compiled`) — it survives `prepare_sync_bitmaps` for exactly this
    // reason — and is emptied here so the next tick re-accumulates cleanly.
    for (segment_id, reason) in host.universe_mut().drain_segment_decompile_events() {
        build_failures.push(ClientOutput::SegmentDecompiled {
            segment: segment_id,
            reason,
        });
    }

    let tick = host.universe().current_tick();
    build_failures.push(ClientOutput::TickCompleted { tick });
    build_failures
}

/// Sim phase of [`NetworkedClient::handle_tick`] — the long-running
/// half. Touches `host` (universe.run + scheduled-mutation apply) and
/// `sim_state` (request bookkeeping). Disjoint from the post-sync
/// phase's borrows so the concurrent wrapper can hold the sim mutex
/// here and re-borrow for the post-sync phase without contention.
///
/// The per-tick drone outputs were
/// ingested by the paired `ReceiveAddonTick` (emitted by the server
/// **immediately before** the paired `ReceiveTick`) via
/// [`apply_drone_outputs`] — universe-queue ingest only, no sim
/// advance. This phase just advances the universe over the
/// already-queued events.
#[doc(hidden)]
pub fn handle_tick_sim_phase_inner(
    host: &mut factory_core::SimHost,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    spatial: &mut SpatialSim,
) -> Vec<ClientOutput> {
    // Construction edge: wrap the paired driver as the addon
    // collection before threading it into the addon-agnostic `tick_sim_inner`.
    let mut addons = ClientAddons::new(spatial);
    tick_sim_inner(host, sim_state, services, &mut addons)
}

/// Bundle-level replay-rejection + cursor advance for a paired
/// `ReceiveAddonTick`, **stashing** the validated bundle for a
/// post-mutation ingest rather than ingesting it inline.
///
/// Drops the entire `outputs` bundle if `server_tick <=
/// sim_state.last_drone_apply_tick` (the bundle has already been
/// applied or is from before a snapshot). The cursor advances even
/// when the dispatched bundle is empty so a later stale ServerTick is
/// still rejected. On pass, the validated `(server_tick, outputs)` is
/// stashed on [`SimState::pending_drone_ingest`]; the actual routing
/// runs in [`ingest_drone_outputs`], invoked from [`tick_sim_inner`]
/// **after** the tick's four mutation-apply families.
///
/// The guard + cursor replay
/// semantics **stay** on `ReceiveAddonTick`; only the *ingest*
/// defers. An inline (pre-mutation) ingest would
/// desync the flight-commit energy reservation / station-slot
/// ABA stamps against the server's post-mutation `enqueue_outputs`.
/// See [`SimState::pending_drone_ingest`] for the full rationale.
fn apply_drone_outputs(
    sim_state: &mut SimState,
    server_tick: Ticks,
    outputs: DroneSegmentOutputs,
    capacity_updates: Arc<[CapacityUpdate]>,
    evicted_suppliers: Arc<[SlotBankRef]>,
    construction_events: Arc<[ConstructionEvent]>,
    cargo_dropped: Arc<[CargoDropped]>,
) {
    if server_tick <= sim_state.last_drone_apply_tick {
        warn!(
            "Dropping stale drone bundle: server_tick={} <= cursor={}",
            server_tick, sim_state.last_drone_apply_tick
        );
        return;
    }
    sim_state.last_drone_apply_tick = server_tick;
    // Stash for post-mutation ingest in `tick_sim_inner`. In
    // the paired protocol the server emits `SendAddonTick` immediately
    // before `SendTick`, so a non-empty stash is always consumed by the
    // very next `ReceiveTick`; a second `ReceiveAddonTick` arriving
    // first would only happen on a server bug (and the monotonic cursor
    // above already rejects a non-advancing tick). Overwriting would
    // silently DROP the prior bundle (a lockstep desync, NOT benign — the
    // client would miss flights the server applied), so the debug_assert
    // is a real tripwire; it cannot occur in the paired protocol over an
    // ordered transport — assert it.
    debug_assert!(
        sim_state.pending_drone_ingest.is_none(),
        "pending_drone_ingest overwritten at tick {}: a ReceiveAddonTick \
         arrived before the paired ReceiveTick consumed the prior bundle",
        server_tick
    );
    sim_state.pending_drone_ingest = Some((server_tick, outputs));
    // Stash the capacity batch under the SAME accept decision.
    // A SEPARATE replay gate would self-reject every same-tick carrier — the
    // cursor was just advanced to `server_tick` above, so `server_tick <=
    // last_drone_apply_tick` would now be true. Same overwrite tripwire.
    debug_assert!(
        sim_state.pending_capacity_updates.is_none(),
        "pending_capacity_updates overwritten at tick {} (paired-protocol invariant)",
        server_tick
    );
    sim_state.pending_capacity_updates = Some((server_tick, capacity_updates));
    // Stash the removed-supplier set under the SAME
    // accept decision (same overwrite tripwire as the capacity carrier).
    debug_assert!(
        sim_state.pending_supplier_evictions.is_none(),
        "pending_supplier_evictions overwritten at tick {} (paired-protocol invariant)",
        server_tick
    );
    sim_state.pending_supplier_evictions = Some((server_tick, evicted_suppliers));
    // Stash this tick's ghost events under the
    // SAME accept decision (same overwrite tripwire as the other carriers).
    debug_assert!(
        sim_state.pending_construction_ingest.is_none(),
        "pending_construction_ingest overwritten at tick {} (paired-protocol invariant)",
        server_tick
    );
    sim_state.pending_construction_ingest = Some((server_tick, construction_events));
    // Stash this tick's observational drop
    // notifications under the SAME accept decision (same overwrite tripwire as
    // the other carriers).
    debug_assert!(
        sim_state.pending_cargo_dropped.is_none(),
        "pending_cargo_dropped overwritten at tick {} (paired-protocol invariant)",
        server_tick
    );
    sim_state.pending_cargo_dropped = Some((server_tick, cargo_dropped));
}

/// Routes a stashed drone/spatial bundle into the per-segment apply
/// queues + per-cancellation queue — the deferred half of
/// [`apply_drone_outputs`].
///
/// Routes each [`FlightInfo`] through [`SpatialSim::enqueue_flight_events`]
/// and each self-contained `CancelOp` through [`SpatialSim::queue_cancel`]
/// — the same entry-points the server uses locally, so server and client
/// apply on the same `dispatch_tick` / `apply_at_tick` (the op
/// carries its own emission-composed flight ref, so the
/// client's `SpatialSim::cancel` sweep matches the server's
/// at every `drone_pipeline_delay` — no cross-bundle `active_flights`
/// compose).
///
/// **Called post-mutation** ([`tick_sim_inner`], after the four
/// mutation-apply families, before `spatial.tick`) so the flight-commit
/// energy reservation + station-generation stamps read the same
/// post-mutation universe state the server's `enqueue_outputs` reads.
/// `current_tick` is identical to the `ReceiveAddonTick` stash
/// site (no `advance_tick` runs between it and this
/// point), so the past-tick guard, enqueue ticks, and same-tick drain
/// semantics match an inline ingest.
///
/// `enqueue_flight_events` takes `&Universe` (it mutates touched segments
/// through their interior `Arc<Mutex<Segment>>`, not the `Universe`
/// struct), and `queue_cancel` does not touch the universe at all — so a
/// shared `core` borrow suffices here, disjoint from the `&mut SpatialSim`.
fn ingest_drone_outputs(
    core: &Universe,
    spatial: &mut SpatialSim,
    server_tick: Ticks,
    outputs: DroneSegmentOutputs,
) {
    let _span = tracing::info_span!("drone_ingest", server_tick).entered();

    // Ingest `FlightInfo` payloads. Each populates touched segments'
    // apply queues with direction-aware Dispatch / Pickup / Delivery /
    // Return events and upserts the render-only `active_flights`
    // registry.
    for flight in outputs.flights {
        spatial.enqueue_flight_events(core, &flight);
    }

    // Route self-contained `CancelOp`s through the universe-level apply
    // queue the server uses, matched on `cancel.apply_at_tick`.
    // Both sides apply on the same tick
    // from the same self-contained op — lockstep determinism for
    // cancellations at every `drone_pipeline_delay`.
    for cancel in outputs.demand_expirations {
        spatial.queue_cancel(cancel);
    }

    // Carry-home redirects: enqueue the redirect `PortDeposit` on
    // `origin_seg` (if this peer holds it) via the SAME path the server's
    // bounce-react used locally — the op carries the ABA stamp + future
    // `at_tick`, so server and client enqueue a byte-identical effect and
    // their `state_hash` stays in lockstep. A partial mirror that doesn't
    // hold `origin_seg` skips silently (per-world delivery guarantees an
    // owner-world subscriber applies it).
    for redeposit in &outputs.bounced_redeposits {
        spatial.apply_bounced_redeposit(core, redeposit);
    }

    // Withdraw-bounce sweeps: a supplier-side withdraw bounced on the
    // server, so the paired (future-keyed) `PortDeposit` on `demander_seg`
    // must be swept before it fabricates phantom cargo. Apply through the SAME
    // path the server's withdraw-bounce react used locally — both peers remove
    // the identical future-keyed effect at this tick, before this tick's wave,
    // so their `state_hash` stays in lockstep. A partial mirror that doesn't
    // hold `demander_seg` never enqueued the deposit, so the sweep is a no-op.
    for sweep in &outputs.withdraw_sweeps {
        spatial.apply_withdraw_bounce_sweep(core, sweep);
    }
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
    registries: &mut OverlayRegistries,
    segment_mutations_applied: Arc<[AppliedSegmentMutation]>,
    world_mutations_applied: Arc<[AppliedWorldMutation]>,
    world_checksums: Arc<[(WorldId, u64)]>,
    // `&mut` because the construction handle-match teardown
    // (`remove_ghost`, below) mutates the mirror's ghost rows + build queue
    // before the per-world spatial checksum is read further down. The
    // checksum read (`world_state_hash`) takes `&self`, so it composes with
    // the `&mut`. Disjoint from the `host: &SimHost` borrow at the call site.
    spatial: &mut SpatialSim,
) -> Vec<ClientOutput> {
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        // A ghost placeholder's HAPPY-path teardown is in
        // `handle_spatial_tick` (AppliedGhostMutation by handle-match), but a
        // CANCELLED scheduled ghost (a `BroadcastCancelled` — disconnect /
        // world-removal / apply-fail) never produces an AppliedGhostMutation,
        // so its placeholder must drop here on the cancellation, symmetric with
        // `pending_constructions` (else the originator's placeholder strands).
        pending_ghost_constructions,
    } = registries;
    let mut outputs: Vec<ClientOutput> = Vec::new();

    // Emit cancellations the sim phase drained from the
    // pending_cancellations queue. Overlay / pending-construction
    // teardown runs here (under services-write); one
    // `ClientOutput::Cancelled` event fires per drained handle.
    let drained = std::mem::take(&mut sim_state.drained_cancellations_this_tick);
    outputs.extend(drain_pending_cancellations_post_sync_inner(
        overlay,
        pending_constructions,
        pending_removals,
        pending_ghost_constructions,
        drained,
    ));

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
    // The ghost-family sibling of the segment drift check above. The
    // authoritative `(handle, id_mappings)` were stashed in `handle_spatial_tick`
    // (the `ReceiveAddonTick`, which lands before this `ReceiveTick`); compare
    // them here — *after* the sim phase's local ghost apply populated
    // `requests.ghost_handle_mappings` — and fold a mismatch into the same
    // full-resync trigger. Without the eager check a diverged ghost free-list
    // mapping could be consumed by a same/later-tick cross-batch
    // `PendingInScheduled` configure before the checksum cadence catches it. An
    // absent local entry (local apply failure / `WorldMissing` abort) is not
    // drift — the cross-batch resolver surfaces it as `UnresolvedHandle`.
    for (handle, authoritative) in std::mem::take(&mut sim_state.pending_ghost_mapping_crosscheck) {
        if let Some(local) = sim_state.requests.ghost_handle_mappings.get(&handle)
            && local != &authoritative
        {
            warn!(
                "Client ghost id_mappings drift on handle {:?}: local != authoritative; \
                 requesting resync",
                handle,
            );
            id_mapping_drift = true;
        }
    }
    if id_mapping_drift && !sim_state.awaiting_resync {
        let at_tick = host.universe().current_tick();
        let local_checksum = Some(spatial.state_hash(host.universe()));
        sim_state.awaiting_resync = true;
        // Id-mapping drift is a full-resync signal — the
        // mismatch could span any subscribed world.
        outputs.push(ClientOutput::RequestResync {
            at_tick,
            local_checksum,
            world_subset: None,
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
        //
        // Drop by the server-allocated **handle**, not `request_id`:
        // `request_id` is client-local (counters start at 0), so a
        // broadcast `AppliedSegmentMutation` from another originator
        // routinely shares one of our entries' `request_id`. Matching the
        // entry's bound handle against `applied.handle` (globally unique)
        // drops only the constructions we originated — a `request_id`-only
        // drop would prematurely tear down a still-in-flight ghost on a
        // colliding cross-client apply (render-only → cosmetic, not a
        // desync, but visible). The handle is always bound by apply time
        // (schedule precedes apply; `rebind_to_handle`).
        let _dropped = pending_constructions.drop_by_handle(applied.handle);
        // Same handle-matched teardown for the twin removal registry: on
        // success the entity is gone from the cache; on per-op failure the
        // affordance just disappears (the entity stays).
        let _dropped_removals = pending_removals.drop_by_handle(applied.handle);
        // Construction handle-match: if this applied core mutation is
        // the born-config `Add` for a replicated ghost (its `add_handle` was
        // learned from a broadcast `GhostCommitting`), drop the mirror ghost
        // here — at the SAME apply tick the real entity appears (the `Add`
        // applied locally in this tick's sim phase), so the ghost-drop and
        // entity-appear coincide with no flicker. **Unconditional** (success
        // OR per-op failure both end the ghost lifecycle) — this MUST
        // mirror the server bridge's Part-B teardown (the same `remove_ghost`,
        // also unconditional); a condition-mismatch between the two would
        // desync the per-world spatial checksum read below. A failed `Add`
        // is torn down the same way (no re-queue/retry — the server bridge
        // broadcasts an observational `GhostBuildFailed` instead).
        if let Some(ghost_id) = sim_state.ghost_add_handles.remove(&applied.handle) {
            spatial.remove_ghost(host.universe(), ghost_id);
        }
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
    //
    // Also fold in the per-world SPATIAL
    // checksums stashed by the paired `ReceiveAddonTick` handler
    // (always-`take` to clear the stash even when empty so a previous
    // tick's value doesn't leak forward). Mismatch on either core or
    // spatial half triggers the same single-`RequestResync` flow.
    // The spatial half is load-bearing:
    // `World::state_hash` is core-only, so
    // drone-count divergence on the spatial side would silently
    // escape a core-only checksum loop.
    let spatial_checksums = std::mem::replace(
        &mut sim_state.pending_spatial_world_checksums,
        Arc::from(Vec::new()),
    );
    let spatial_checksum_map: std::collections::BTreeMap<WorldId, u64> =
        spatial_checksums.iter().copied().collect();
    if !world_checksums.is_empty() && !sim_state.awaiting_resync {
        for &(world_id, server_core_hash) in world_checksums.iter() {
            let local_core_hash = host.universe().world_state_hash(world_id);
            let core_mismatch = local_core_hash != Some(server_core_hash);
            // Spatial half of the per-world
            // checksum. The server's `spatial_world_hashes` keys ==
            // `world_hashes` keys (see the factory-server emit),
            // so every server-checksummed world should have a paired
            // spatial entry on cadenced ticks. If absent (a
            // server sending only the core half), treat as a
            // server-side omission rather than a mismatch — the core
            // comparison still catches structural divergence.
            let spatial_mismatch = match spatial_checksum_map.get(&world_id).copied() {
                Some(server_spatial_hash) => {
                    let local_spatial_hash = spatial.world_state_hash(host.universe(), world_id);
                    local_spatial_hash != Some(server_spatial_hash)
                }
                None => false,
            };
            if core_mismatch || spatial_mismatch {
                let at_tick = host.universe().current_tick();
                if core_mismatch {
                    match local_core_hash {
                        Some(h) => warn!(
                            "Client-side desync detected at tick {} (world {:?}, core): \
                             local={:016x}, server={:016x}; requesting resync",
                            at_tick, world_id, h, server_core_hash
                        ),
                        None => warn!(
                            "Client-side structural divergence at tick {} (world {:?} \
                             not present locally, server core={:016x}); requesting resync",
                            at_tick, world_id, server_core_hash
                        ),
                    }
                }
                if spatial_mismatch {
                    let server_spatial = spatial_checksum_map.get(&world_id).copied().unwrap_or(0);
                    let local_spatial = spatial.world_state_hash(host.universe(), world_id);
                    warn!(
                        "Client-side desync detected at tick {} (world {:?}, spatial): \
                         local={:?}, server={:016x}; requesting resync",
                        at_tick, world_id, local_spatial, server_spatial
                    );
                }
                sim_state.awaiting_resync = true;
                // Checksum mismatch is a full-resync signal.
                // `local_checksum` reports the core-side local hash
                // (the existing wire contract); the spatial half is
                // included in the warn log above.
                outputs.push(ClientOutput::RequestResync {
                    at_tick,
                    local_checksum: local_core_hash,
                    world_subset: None,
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
        let entry = match overlay.drop_entry(key) {
            Some(entry) => entry,
            None => continue,
        };
        // Config-class entries (`predicted: None`) carry no return
        // value — there's nothing to compare. Applying successfully
        // (i.e. not in `operation_failures`, handled above) ends their
        // lifecycle silently; the local sim now reflects the config and
        // the projection's miss path serves the authoritative state. A
        // per-op apply failure already snapped back via the failure
        // branch above.
        let predicted = match entry.predicted {
            Some(predicted) => predicted,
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
        (OpPrediction::SlotAddItems(p), OpResult::SlotAddItems(a)) => p == a,
        (OpPrediction::SlotRemoveItems(p), OpResult::SlotRemoveItems(a)) => p == a,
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
    spatial: &SpatialSim,
) {
    post_tick_sync(host.universe(), spatial, sim_state, services);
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
    spatial: &SpatialSim,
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
            services.apply_dirty_caches(
                world_id,
                &segment,
                spatial,
                universe.slot_limit_registry(),
                tick,
            );
            services.sync_entities(&mut segment, spatial, universe.slot_limit_registry(), tick);
        }
    }
    let tick = universe.current_tick();
    sim_state.world_sync_scratch.clear();
    sim_state
        .world_sync_scratch
        .extend(universe.worlds_iter().map(|(id, _)| id));
    for &world_id in &sim_state.world_sync_scratch {
        services.sync_fluid_network_pools(universe, world_id, tick);
    }
    // Publish the addon render half (drone flights) from the sim half into
    // the services-resident projection. Generation-gated: idle ticks copy
    // nothing. This is the primary (Phase-2) publish; the networked path
    // runs a second generation-gated publish after its post-sync phase (see
    // `handle_tick`) to catch sim-half mutations that phase makes.
    services.publish_spatial_render(spatial);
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
    assigned_worlds: Vec<WorldId>,
) -> Vec<ClientOutput> {
    // Mirror the assigned worlds into the local universe with placeholder
    // coords so a subsequent `UniverseSnapshot` has the right world set
    // to overwrite; the authoritative snapshot replaces these placeholders
    // with real coords + state on receipt.
    for &world_id in &assigned_worlds {
        universe.ensure_world(world_id, factory_spatial::WorldCoords::default());
    }
    sim_state.assigned_worlds = assigned_worlds;
    sim_state.state = ClientState::Running;
    // Defensive: a fresh session must not consume a drone
    // bundle stashed under a prior one. `handle_disconnected_inner`
    // already clears it on teardown; this covers any path that reaches
    // `Running` with a stale stash (session
    // boundary — complements the resync clears).
    sim_state.pending_drone_ingest = None;
    sim_state.pending_capacity_updates = None;
    sim_state.pending_supplier_evictions = None;
    // Drop the stale per-tick ghost-event stash and the
    // session-scoped `add_handle → ghost` link map (the mirror's ghost
    // rows + build queue are rebuilt from the resync carriers).
    sim_state.pending_construction_ingest = None;
    // Drop the stale per-tick cargo-drop notification stash too.
    sim_state.pending_cargo_dropped = None;
    sim_state.ghost_add_handles.clear();
    sim_state.pending_ghost_mapping_crosscheck.clear();
    // Drop any pending subscribe-driven resync completion — the deferred
    // bundle it waits on is per-session and won't survive into a fresh session
    // (symmetric with `handle_disconnected_inner`, which clears it on teardown;
    // this covers any path that reaches `Running` with a stale stash).
    sim_state.pending_subscribe_resync_completions.clear();

    info!(
        "Received welcome with {} assigned worlds",
        sim_state.assigned_worlds.len()
    );

    vec![ClientOutput::Ready]
}

#[doc(hidden)]
/// Classifier: returns `true` for state-mutating
/// [`ClientInput`] variants that must be buffered while
/// `awaiting_resync` is set. Resync-bundle inputs
/// ([`ClientInput::ReceiveUniverseContext`], `ReceiveWorldSnapshot`,
/// `ReceiveResyncComplete`), pure-rejection inputs, and `Disconnected`
/// apply immediately.
/// Returns whether a buffered input is "stale" relative to `at_tick`
/// (the resync snapshot tick) and should be discarded on `ResyncComplete`
/// drain. An input is stale when its effective apply tick is `<= at_tick`,
/// because the bundle already reflects that effect:
///
/// - `ReceiveTick { tick }`: the tick is at-or-before `T_snap`; the
///   bundle is start-of-`T_snap` state.
/// - `Receive*MutationScheduled { apply_at_tick }`: the mutation either
///   already applied (excluded from bundle, effects baked into state)
///   or was cancelled (likewise excluded). Re-queueing it would
///   double-apply.
/// - `ReceiveCancelled { cancel_at_tick }`: the cancel applies in the
///   past; the bundle excluded the cancelled mutation. Replaying the
///   cancel against the post-bundle queue is a no-op at best and
///   orphans the entry in the worst case.
/// - `ReceiveUniverseMutationApplied { apply_at_tick }`: the apply
///   already landed on the server; bundle reflects post-apply state.
///   No id mappings are carried on the universe-tier applied payload
///   (none of today's ops mint wire-visible ids), so no information
///   is lost.
/// Effective tick of a generic per-tick addon frame
/// ([`ClientInput::ReceiveAddonTick`]) — the thin-layer decode of the tick
/// the typed payload carries (at N=1 `SpatialTick::tick`). `None` on an
/// unregistered tag or malformed payload (treated as not-stale → applied,
/// where `apply_drone_outputs`' own replay cursor is the backstop).
fn addon_tick_frame_tick(tag: AddonTag, payload: &[u8]) -> Option<Ticks> {
    if tag != SPATIAL_ADDON_TAG {
        return None;
    }
    decode_addon_frame::<SpatialTick>(payload)
        .ok()
        .map(|t| t.tick)
}

/// Full-resync staleness-comparison tick for a generic scheduled addon
/// frame ([`ClientInput::ReceiveAddonScheduled`]) — **arm-aware**, because
/// the spatial tiers rebuild from two different sources (see the
/// tier-divergent key rule in [`is_stale_buffered_input`]):
///
/// - `Segment` / `Ghost` are **bundle-rebuilt** (the per-world snapshot
///   bundle is authoritative), so their staleness key is `accepted_at_tick`
///   — an entry accepted at or before the cut is already spoken for by its
///   world's bundle.
/// - `Universe` is **replay-rebuilt** (its rebuild source is the buffered
///   full-resync replay, whose entries were all accepted pre-cut), so it
///   keeps the `apply_at_tick` key — an accepted-at key would drop the
///   entire replay.
///
/// `None` on an unregistered tag or malformed payload (treated as not-stale
/// → applied, where the apply-tick drain / handler dedupe is the backstop).
fn addon_scheduled_frame_staleness_tick(tag: AddonTag, payload: &[u8]) -> Option<Ticks> {
    if tag != SPATIAL_ADDON_TAG {
        return None;
    }
    decode_addon_frame::<factory_drone::mutation::SpatialAddonScheduled>(payload)
        .ok()
        .map(|s| match s {
            factory_drone::mutation::SpatialAddonScheduled::Segment(s) => s.accepted_at_tick,
            factory_drone::mutation::SpatialAddonScheduled::Ghost(g) => g.accepted_at_tick,
            factory_drone::mutation::SpatialAddonScheduled::Universe(u) => u.apply_at_tick,
        })
}

pub(crate) fn is_stale_buffered_input(
    input: &ClientInput,
    at_tick: Ticks,
    kind: factory_protocol::ResyncKind,
) -> bool {
    match kind {
        factory_protocol::ResyncKind::Full => match input {
            ClientInput::ReceiveTick { tick, .. } => *tick <= at_tick,
            // Paired with `ReceiveTick`
            // (same `tick`) — drop the addon half on the same
            // staleness predicate so a dropped core tick's drone
            // ingest is dropped too (also covered defensively by
            // `apply_drone_outputs`' own `tick <= last_drone_apply_tick`
            // cursor, which full resync resets to `at_tick`). The tick is
            // decoded from the opaque payload by the thin-layer helper.
            ClientInput::ReceiveAddonTick { tag, payload } => {
                addon_tick_frame_tick(*tag, payload).is_some_and(|t| t <= at_tick)
            }
            // Tier-divergent staleness key. The scheduled tiers rebuild from
            // two different sources at a full resync, so they key on two
            // different ticks:
            //   - **Bundle-rebuilt** (segment / world-power-topology /
            //     spatial-segment / ghost): the per-world snapshot bundle is
            //     the authoritative post-resync set. An entry accepted at or
            //     before the cut is bundle-covered — reshipped if still
            //     pending, deliberately absent if applied or cancelled pre-cut
            //     — so drop the broadcast and let the bundle speak. Key on
            //     `accepted_at_tick`. (Keying on `apply_at_tick` here leaks:
            //     an op accepted AND cancelled inside the awaiting window has
            //     `apply_at_tick > at_tick`, so the apply-at key would KEEP the
            //     Scheduled while its paired Cancelled — keyed `cancel_at_tick
            //     <= at_tick` — is dropped, refiring an op the server never
            //     applied.) An entry accepted after the cut is genuinely new
            //     and kept; bundles install before this drain, so the ingest's
            //     handle-dedupe makes the keep idempotent.
            //   - **Replay-rebuilt** (universe / spatial-universe): rebuilt
            //     from the buffered replay, whose entries were all accepted
            //     pre-cut, so they must key on `apply_at_tick` (an accepted-at
            //     key would drop the whole replay).
            //
            // Ordered-delivery assumption + the unordered same-tick sliver:
            // `accepted <= cut ⇒ bundle-covered` holds when the resync stream
            // is delivered in order relative to broadcasts (true of the
            // server's synchronous single-`at_tick` snapshot build). Under an
            // unordered transport a post-build broadcast with `accepted_at_tick
            // == at_tick` arriving before the terminator would be dropped while
            // absent from the bundle (op lost → hash-covered churn, healed by
            // the next resync) — where the old apply-at key would have kept it.
            // `<=` (not `<`) is still correct: it fully closes the in-window
            // cancel leak under ordered delivery, and the unordered same-tick
            // sliver is strictly narrower than the unordered exposure that
            // exists regardless.
            ClientInput::ReceiveSegmentMutationScheduled(s) => s.accepted_at_tick <= at_tick,
            ClientInput::ReceiveWorldMutationScheduled(s) => s.accepted_at_tick <= at_tick,
            ClientInput::ReceiveAddonScheduled { tag, payload } => {
                addon_scheduled_frame_staleness_tick(*tag, payload).is_some_and(|t| t <= at_tick)
            }
            ClientInput::ReceiveUniverseMutationScheduled(s) => s.apply_at_tick <= at_tick,
            ClientInput::ReceiveUniverseMutationApplied(a) => a.apply_at_tick <= at_tick,
            ClientInput::ReceiveCancelled(c) => c.cancel_at_tick <= at_tick,
            _ => false,
        },
        // Subscribe-driven: no at_tick-based filter — the deferred
        // bundle apply waits for the cursor to reach its `at_tick`,
        // and Scheduled/Cancelled broadcasts for old worlds during
        // the resync window are new events that must apply.
        // Handler-level dedupe-by-handle catches new-world entries
        // that the bundle already accounted for.
        factory_protocol::ResyncKind::SubscribeDriven => false,
    }
}

pub(crate) fn is_bufferable_during_resync(input: &ClientInput) -> bool {
    match input {
        // Apply immediately — resync-bundle stream. The addon
        // siblings ride the same stream:
        // `ReceiveAddonUniverseContext` applies immediately like its
        // core pair; `ReceiveAddonWorldSnapshot` applies immediately
        // too (it only stashes the addon half for the paired core
        // `ReceiveWorldSnapshot` trigger).
        ClientInput::ReceiveUniverseContext { .. }
        | ClientInput::ReceiveAddonUniverseContext { .. }
        | ClientInput::ReceiveWorldSnapshot { .. }
        | ClientInput::ReceiveAddonWorldSnapshot { .. }
        | ClientInput::ReceiveResyncComplete { .. }
        // Apply immediately — pure-rejection has no state to race
        // with the resync apply.
        | ClientInput::ReceiveSegmentMutationRejected(_)
        | ClientInput::ReceiveWorldMutationRejected(_)
        | ClientInput::ReceiveAddonMutationRejected { .. }
        | ClientInput::ReceiveSubscribeRejected(_)
        // Connection-shutdown signals are processed regardless of
        // sync state.
        | ClientInput::Disconnected
        // Welcome wouldn't normally arrive while AwaitingResync (the
        // flag isn't set yet pre-welcome) but defense-in-depth: apply.
        | ClientInput::ReceiveWelcome { .. } => false,

        // Buffer everything else — these mutate state that the
        // resync stream is rewriting. `ReceiveAddonTick` buffers
        // alongside its paired `ReceiveTick`
        // so the addon-then-core arrival order is preserved
        // through the FIFO drain.
        ClientInput::ReceiveTick { .. }
        | ClientInput::ReceiveAddonTick { .. }
        | ClientInput::ReceiveSegmentMutationScheduled(_)
        | ClientInput::ReceiveWorldMutationScheduled(_)
        | ClientInput::ReceiveAddonScheduled { .. }
        | ClientInput::ReceiveUniverseMutationScheduled(_)
        | ClientInput::ReceiveUniverseMutationApplied(_)
        | ClientInput::ReceiveCancelled(_)
        | ClientInput::ReceiveWorldSubscribed(_)
        | ClientInput::ReceiveWorldUnsubscribed(_) => true,
    }
}

/// Applies a per-world bundle to the universe AND to the
/// client SimState. Universe-side: [`Universe::apply_world_snapshot`]
/// REPLACE-installs the world's per-world state. SimState-side:
/// rehydrates pending scheduled mutations (segment + world) and
/// handle-mapping mirror entries from the bundle so the cross-batch
/// resolver can resolve refs at apply time without the server having
/// to pre-rewrite ops. ClientServices-side: clears render-cache
/// observations keyed by the (old) segment IDs of this world so the
/// next sync_entities pass rebuilds fresh from the bundle's segment
/// state — without this the renderer reads stale entries for
/// SegmentIds reused by the new segments.
///
/// **Deferred apply**: if `bundle.at_tick >
/// universe.current_tick()` (subscribe-driven resync, where the
/// universe cursor is still behind the snapshot tick because we
/// didn't `set_current_tick` on the resync stream), the bundle is
/// stashed in `sim_state.deferred_world_bundles` and applied later by
/// [`apply_deferred_world_bundles_inner`] once the universe advances
/// via buffered `ServerTick`s. Otherwise (full resync — universe
/// already at `at_tick` from `apply_universe_context`), apply
/// immediately.
#[doc(hidden)]
pub fn handle_world_snapshot_bundle_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    // Threaded for the
    // `apply_spatial_world_bundle`/`queue_cancel` reached via
    // `apply_world_snapshot_bundle_immediate_inner`. Named `spatial_sim`
    // (not `spatial`) — the popped `SpatialWorldBundle` local binds
    // `spatial`.
    spatial_sim: &mut SpatialSim,
    bundle: factory_protocol::WorldSnapshotBundle,
) -> Vec<ClientOutput> {
    // Pop the paired `SpatialWorldBundle`
    // the server emitted immediately before this core bundle (stashed
    // by the `ReceiveAddonWorldSnapshot` handler). This (core) input
    // is the trigger that runs the defer-or-apply decision on the
    // pair; the two halves defer and apply together (core then
    // spatial — `apply_spatial_world_bundle` consumes the
    // `existing_segments` the core `apply_world_snapshot` returns).
    let Some(spatial) = sim_state
        .pending_spatial_world_bundles
        .remove(&bundle.world_id)
    else {
        tracing::warn!(
            "WorldSnapshotBundle for {:?} arrived without its paired \
             SpatialWorldBundle (misordered/dropped wire stream); dropping \
             — a fresh full resync should recover",
            bundle.world_id,
        );
        return vec![];
    };
    let current = universe.current_tick();
    let at_tick = bundle.at_tick;
    if at_tick > current {
        // Subscribe-driven: defer until catch-up drain advances
        // universe to bundle.at_tick. Old-world segments would be
        // stranded behind a `set_current_tick` jump, so we let
        // buffered ticks drive the cursor naturally. The spatial half
        // defers with it (same `at_tick`).
        sim_state
            .deferred_world_bundles
            .entry(at_tick)
            .or_default()
            .push((bundle, spatial));
        return vec![];
    }
    if at_tick < current {
        tracing::warn!(
            "Dropping stale WorldSnapshotBundle at_tick={at_tick} (universe \
             already at {current}); a fresh full resync should follow",
        );
        return vec![];
    }
    apply_world_snapshot_bundle_immediate_inner(
        universe,
        sim_state,
        services,
        spatial_sim,
        bundle,
        spatial,
    )
}

/// Applies a `(WorldSnapshotBundle, SpatialWorldBundle)`
/// pair whose `at_tick` matches `universe.current_tick()`. Split out
/// from [`handle_world_snapshot_bundle_inner`] so the deferred-apply
/// path in [`apply_deferred_world_bundles_inner`] can reuse the same
/// body without re-checking the `at_tick > current` branch.
///
/// Applies the core half via
/// [`Universe::apply_world_snapshot`] (which returns the
/// `existing_segments` it dropped), then the spatial half via
/// [`Universe::apply_spatial_world_bundle`] (core-then-spatial — the
/// spatial applier reads the post-apply `segment_to_world` + the
/// returned `existing_segments` for the flight-evict set). The
/// `pending_demand_expired_applies_touching_world` queue path stays
/// here (sourced from the spatial half).
#[doc(hidden)]
pub fn apply_world_snapshot_bundle_immediate_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    // `apply_spatial_world_bundle`
    // / `queue_cancel` live on `SpatialSim`. Named `spatial_sim`
    // (not `spatial`) because the `spatial: SpatialWorldBundle`
    // param (the wire bundle whose fields this body reads) already
    // binds `spatial`.
    spatial_sim: &mut SpatialSim,
    bundle: factory_protocol::WorldSnapshotBundle,
    spatial: SpatialWorldBundle,
) -> Vec<ClientOutput> {
    let world_id = bundle.world_id;
    // The tick the server extracted this bundle at. The scrub cutoff below
    // reads it: accepted-at-or-before-the-cut is bundle-covered.
    let bundle_at_tick = bundle.at_tick;
    // The bundle's segment ids, hoisted above the scrub so the two
    // segment-scoped predicates can recognize an about-to-install segment
    // as in-world (see the segment-key note below). Also drives the
    // render-cache clear + overlay drop further down.
    let bundle_segment_ids: std::collections::BTreeSet<SegmentId> =
        bundle.segments.iter().map(|(id, _)| *id).collect();

    // Bundle REPLACE reconciliation: drop this world's prior scheduled
    // entries so the bundle's `pending_*_mutations` becomes the
    // authoritative set — but only the entries the bundle actually
    // covers. An entry is bundle-covered iff it targets this world AND was
    // accepted at or before the cut (`accepted_at_tick <= bundle_at_tick`):
    // such an entry is either reshipped in the bundle's pending list (still
    // in flight at the cut) or deliberately absent (applied / cancelled
    // pre-cut), so dropping it and reinstalling from the bundle is a clean
    // REPLACE. An entry accepted AFTER the cut cannot be in the bundle
    // (built at the cut) — the server still applies it, so it must survive
    // the scrub (retain-polarity inverts: *retain* when not-in-world OR
    // accepted-after-cut).
    //
    // Segment-key note: the two segment-scoped tiers broaden "in this
    // world" to `world_for_segment(seg) == Some(world_id) ||
    // bundle_segment_ids.contains(&seg)`. Without the second disjunct a
    // subscribe-driven install has a hole: a Scheduled for the new world's
    // segment, buffered then re-ingested before the deferred install (kept
    // by the `SubscribeDriven => false` staleness arm), sits in the queue
    // while `world_for_segment` still returns `None` (the segment isn't
    // installed yet). The scrub would retain it and the dedup-free install
    // push below would duplicate the handle → double-apply. The world- and
    // ghost-tiers need no broadening — they key on the wire `world_id`,
    // already populated.
    let mut empty_segment_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_mutations.iter_mut() {
        entries.retain(|m| {
            let in_world = universe.world_for_segment(m.segment_id) == Some(world_id)
                || bundle_segment_ids.contains(&m.segment_id);
            !(in_world && m.accepted_at_tick <= bundle_at_tick)
        });
        if entries.is_empty() {
            empty_segment_ticks.push(*tick);
        }
    }
    for tick in empty_segment_ticks {
        sim_state.requests.scheduled_mutations.remove(&tick);
    }
    let mut empty_world_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_power_topology.iter_mut() {
        entries.retain(|r| !(r.world_id == world_id && r.accepted_at_tick <= bundle_at_tick));
        if entries.is_empty() {
            empty_world_ticks.push(*tick);
        }
    }
    for tick in empty_world_ticks {
        sim_state.requests.scheduled_power_topology.remove(&tick);
    }
    // Spatial-segment sibling — same segment-scoped predicate as the core
    // segment tier above.
    let mut empty_spatial_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_spatial.iter_mut() {
        entries.retain(|m| {
            let in_world = universe.world_for_segment(m.segment_id) == Some(world_id)
                || bundle_segment_ids.contains(&m.segment_id);
            !(in_world && m.accepted_at_tick <= bundle_at_tick)
        });
        if entries.is_empty() {
            empty_spatial_ticks.push(*tick);
        }
    }
    for tick in empty_spatial_ticks {
        sim_state.requests.scheduled_spatial.remove(&tick);
    }
    // Ghost sibling — WORLD-keyed (like the power-topology tier). The
    // world_id-keyed scrub is what prevents a reshipped ghost the client
    // already queued from a prior broadcast becoming a duplicate handle.
    let mut empty_ghost_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_ghost.iter_mut() {
        entries.retain(|m| !(m.world_id == world_id && m.accepted_at_tick <= bundle_at_tick));
        if entries.is_empty() {
            empty_ghost_ticks.push(*tick);
        }
    }
    for tick in empty_ghost_ticks {
        sim_state.requests.scheduled_ghost.remove(&tick);
    }

    // Clear ClientServices observations for (old) segments in this
    // world AND for the (new) bundle's segments. Both sets — the
    // intersection (segments reused with the same SegmentId across
    // REPLACE) is the dangerous case: cache entries keyed by
    // SegmentId would observe state from the pre-REPLACE segment
    // even though that segment was wiped. Removing both sets gives
    // a clean slate; the next `sync_entities` pass rebuilds caches
    // from the post-REPLACE segment state.
    //
    // Capture pre-REPLACE segments first; the post-apply universe
    // no longer has them in `world(world_id)`.
    let pre_replace_segments: Vec<SegmentId> = universe
        .world(world_id)
        .map(|w| w.segments().collect())
        .unwrap_or_default();
    for seg_id in &pre_replace_segments {
        services.remove_segment(*seg_id);
    }
    // The bundle's segment ids (`bundle_segment_ids`, collected above the
    // scrub) — clear their caches too.
    for seg_id in &bundle_segment_ids {
        services.remove_segment(*seg_id);
    }

    // Drop overlay + pending-construction entries whose
    // target segment lives in this world. The REPLACE invalidates
    // every prediction we made against the pre-snapshot state of W;
    // entries for other still-live worlds stay intact. Combine
    // pre/post sets so we cover both "old segment got wiped" and
    // "new bundle reuses the same SegmentId" cases.
    let affected_segments: std::collections::BTreeSet<SegmentId> = pre_replace_segments
        .iter()
        .copied()
        .chain(bundle_segment_ids.iter().copied())
        .collect();
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        pending_ghost_constructions,
    } = services.split_overlay_and_pending_mut();
    overlay.drop_for_segments(&affected_segments);
    pending_constructions.drop_for_segments(&affected_segments);
    pending_removals.drop_for_segments(&affected_segments);
    // This world's ghost-placement placeholders are stale too.
    pending_ghost_constructions.drop_for_segments(&affected_segments);

    // Apply the universe-side slice. The world bucket is minted
    // either by `apply_universe_context` (full resync) or by
    // `ensure_world` on the prior `ReceiveWorldSubscribed`
    // (subscribe-driven). A `WorldNotFound` here means a misordered
    // or replayed wire stream — log and drop; the surrounding
    // checksum-mismatch loop will trigger a fresh full resync.
    let pending_demand_expired_applies_touching_world =
        spatial.pending_demand_expired_applies_touching_world;
    // Core half first (returns the
    // `existing_segments` it dropped), then the spatial half consumes
    // that set for the flight-evict membership + installs
    // `segment_spatial` / upserts `active_flights`.
    let existing_segments =
        match universe.apply_world_snapshot(world_id, bundle.world, bundle.segments) {
            Ok(existing_segments) => existing_segments,
            Err(err) => {
                tracing::warn!(
                    "Dropping WorldSnapshotBundle for {:?}: {} — a full resync should recover",
                    world_id,
                    err,
                );
                return vec![];
            }
        };
    spatial_sim.apply_spatial_world_bundle(
        universe,
        world_id,
        &existing_segments,
        spatial.active_flights_touching_world,
        spatial.segment_spatial_touching_world,
        spatial.construction_build_queue,
        spatial.construction_depot,
        spatial.construction_flights,
        spatial.construction_build_time,
        spatial.construction_transport_cost,
    );
    // Merge the bundle's filtered self-contained CancelOp queue into
    // the client's universe. Each op's
    // apply_at_tick is preserved; the per-tick
    // `apply_due_demand_expirations` pass picks them up when the
    // universe reaches the named tick.
    for cancel in pending_demand_expired_applies_touching_world {
        spatial_sim.queue_cancel(cancel);
    }

    // Install bundle's pending mutations. Our own `Add*` ops also
    // rehydrate the pending-construction registry: the
    // `drop_for_segments` above wiped this world's preview entries,
    // and the bundle's scheduled set is the authoritative in-flight
    // list post-resync — without the re-push, a player mid-
    // construction would see their ghosts vanish until apply time.
    // The bundle reships the server-allocated handles, so entries
    // bind directly (the `SegmentMutationScheduled` broadcast that
    // would normally `rebind_to_handle` already ran before the
    // snapshot was cut). Ownership matches
    // `handle_segment_mutation_scheduled_inner`'s rule: strict
    // `my_client_id` equality when known, never `Server`. With
    // `my_client_id` unset (listen-host / offline) the scheduled
    // handler corroborates via its pending-map removal; the resync
    // equivalent is the `request_to_handle` forward index, which
    // only ever holds our own requests (inserted under the scheduled
    // handler's `is_ours` gate, removed at apply/reject/cancel —
    // exactly when the registry entry dies too).
    //
    // Own-op ack rehydrate: for an own request accepted *inside* the
    // full-resync window, the accept broadcast was dropped by the
    // accepted-at staleness filter, so its originator ack never ran. The
    // bundle reships the entry, so re-run the ack the dropped broadcast
    // would have: claim the still-live `pending` entry, record the handle,
    // and surface the family's `*MutationAccepted`. Gating on
    // `pending.remove(..).is_some()` makes this a no-op for an own op
    // already acked pre-window (its `pending` entry is gone), and
    // idempotent against a later post-cut re-delivery of the same
    // broadcast (its own `pending.remove` then finds nothing). Limitation:
    // with `my_client_id` unset the `request_to_handle.contains` ownership
    // fallback can't recognize an in-window-accepted op (its Scheduled
    // never inserted the handle), so this only rehydrates for networked
    // clients (which always have `my_client_id`) — the offline/test
    // fallback is narrowed, not covered. The complementary residual (an own
    // op accepted AND terminally resolved in-window) is unrecoverable
    // client-side and left as a bounded stuck-`pending` leak.
    let mut outputs: Vec<ClientOutput> = Vec::new();
    let OverlayRegistries {
        pending_constructions,
        pending_removals,
        pending_ghost_constructions,
        ..
    } = services.split_overlay_and_pending_mut();
    for s in bundle.pending_segment_mutations {
        let is_ours = match (s.origin, sim_state.my_client_id) {
            (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => {
                sender == my_id
            }
            (factory_protocol::ScheduledMutationOrigin::Client(_), None) => sim_state
                .requests
                .request_to_handle
                .contains_key(&s.request_id),
            (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
        };
        if is_ours {
            for (op_index, op) in s.operations.iter().enumerate() {
                let key = crate::overlay::RequestKey {
                    request_id: s.request_id,
                    op_index: op_index as u32,
                };
                if let Some(spec) = crate::pending_constructions::ConstructionSpec::from_op(op) {
                    pending_constructions.push(crate::pending_constructions::PendingConstruction {
                        key,
                        segment_id: s.segment_id,
                        spec,
                        handle: Some(s.handle),
                    });
                }
                // Re-push the twin removal registry from the bundle's
                // Remove* ops (handle bound directly from the reshipped
                // entry, same as constructions).
                if let Some(spec) = crate::pending_removals::RemovalSpec::from_op(op) {
                    pending_removals.push(crate::pending_removals::PendingRemoval {
                        key,
                        segment_id: s.segment_id,
                        spec,
                        handle: Some(s.handle),
                    });
                }
            }
            // In-window-accepted own op — rehydrate the dropped ack.
            if sim_state.requests.pending.remove(&s.request_id).is_some() {
                sim_state
                    .requests
                    .request_to_handle
                    .insert(s.request_id, s.handle);
                outputs.push(ClientOutput::SegmentMutationAccepted {
                    request_id: s.request_id,
                    apply_at_tick: s.apply_at_tick,
                });
            }
        }
        let apply_at_tick = s.apply_at_tick;
        sim_state
            .requests
            .scheduled_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(s);
    }
    for r in bundle.pending_world_mutations {
        // Same in-window-accepted own-op ack rehydrate as the segment tier
        // (the power-topology tier has no eager registry to rebuild).
        let is_ours = match (r.origin, sim_state.my_client_id) {
            (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => {
                sender == my_id
            }
            (factory_protocol::ScheduledMutationOrigin::Client(_), None) => sim_state
                .requests
                .request_to_handle
                .contains_key(&r.request_id),
            (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
        };
        if is_ours && sim_state.requests.pending.remove(&r.request_id).is_some() {
            sim_state
                .requests
                .request_to_handle
                .insert(r.request_id, r.handle);
            outputs.push(ClientOutput::WorldMutationAccepted {
                request_id: r.request_id,
                apply_at_tick: r.apply_at_tick,
            });
        }
        let apply_at_tick = r.apply_at_tick;
        sim_state
            .requests
            .scheduled_power_topology
            .entry(apply_at_tick)
            .or_default()
            .push(r);
    }
    // Install the spatial-segment sibling.
    // Source is `spatial.pending_spatial_segment_mutations`, the
    // `SpatialWorldBundle` field populated server-side by
    // `build_spatial_world_bundle`.
    for s in spatial.pending_spatial_segment_mutations {
        // Same in-window-accepted own-op ack rehydrate as the segment tier.
        let is_ours = match (s.origin, sim_state.my_client_id) {
            (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => {
                sender == my_id
            }
            (factory_protocol::ScheduledMutationOrigin::Client(_), None) => sim_state
                .requests
                .request_to_handle
                .contains_key(&s.request_id),
            (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
        };
        if is_ours && sim_state.requests.pending.remove(&s.request_id).is_some() {
            sim_state
                .requests
                .request_to_handle
                .insert(s.request_id, s.handle);
            outputs.push(ClientOutput::SpatialMutationAccepted {
                request_id: s.request_id,
                apply_at_tick: s.apply_at_tick,
            });
        }
        let apply_at_tick = s.apply_at_tick;
        sim_state
            .requests
            .scheduled_spatial
            .entry(apply_at_tick)
            .or_default()
            .push(s);
    }

    // Install the ghost-family sibling. Source is
    // `spatial.pending_ghost_mutations`, the `SpatialWorldBundle` field the
    // server populates in `build_spatial_world_bundle`. Our own ghost
    // placements ALSO rehydrate the `pending_ghost_constructions` registry:
    // the `drop_for_segments` above wiped this world's preview entries, so
    // without the re-push a player mid-placement would see their ghosts
    // vanish until apply time. The bundle reships the server-allocated
    // handle, so entries bind directly (same ownership + handle-binding
    // convention as the segment-family rehydrate above).
    for s in spatial.pending_ghost_mutations {
        let is_ours = match (s.origin, sim_state.my_client_id) {
            (factory_protocol::ScheduledMutationOrigin::Client(sender), Some(my_id)) => {
                sender == my_id
            }
            (factory_protocol::ScheduledMutationOrigin::Client(_), None) => sim_state
                .requests
                .request_to_handle
                .contains_key(&s.request_id),
            (factory_protocol::ScheduledMutationOrigin::Server, _) => false,
        };
        if is_ours {
            for (op_index, op) in s.operations.iter().enumerate() {
                match op {
                    factory_drone::mutation::GhostOp::PlaceGhost { spec, segment, .. } => {
                        pending_ghost_constructions.push(
                            crate::pending_constructions::PendingConstruction {
                                key: crate::overlay::RequestKey {
                                    request_id: s.request_id,
                                    op_index: op_index as u32,
                                },
                                segment_id: *segment,
                                // Render placeholder = the born-config target
                                // (the bill has no render surface here).
                                spec: spec.target.clone(),
                                handle: Some(s.handle),
                            },
                        );
                    }
                    // A configure has no eager placeholder to rehydrate (its
                    // in-flight fold is render-only); the reshipped op still
                    // applies at `apply_at_tick` via `scheduled_ghost` below.
                    factory_drone::mutation::GhostOp::ConfigureGhost { .. } => {}
                    // A cancel has no eager render to rehydrate either;
                    // the reshipped op applies via `scheduled_ghost` below.
                    factory_drone::mutation::GhostOp::CancelGhost { .. } => {}
                    // A capacity config has no eager render; the
                    // reshipped op applies via `scheduled_ghost` below.
                    factory_drone::mutation::GhostOp::SetConstructionCapacity { .. } => {}
                    // Likewise the build-time config.
                    factory_drone::mutation::GhostOp::SetConstructionBuildTime { .. } => {}
                    // The depot ops + trip-cost config have no eager render
                    // either; the reshipped ops apply via `scheduled_ghost`.
                    factory_drone::mutation::GhostOp::PlaceConstructionDepot { .. }
                    | factory_drone::mutation::GhostOp::RemoveConstructionDepot
                    | factory_drone::mutation::GhostOp::SetConstructionTransportCost { .. } => {}
                }
            }
            // In-window-accepted own ghost op — rehydrate the dropped ack
            // (same discipline as the segment tier).
            if sim_state.requests.pending.remove(&s.request_id).is_some() {
                sim_state
                    .requests
                    .request_to_handle
                    .insert(s.request_id, s.handle);
                outputs.push(ClientOutput::GhostMutationAccepted {
                    request_id: s.request_id,
                    apply_at_tick: s.apply_at_tick,
                });
            }
        }
        let apply_at_tick = s.apply_at_tick;
        sim_state
            .requests
            .scheduled_ghost
            .entry(apply_at_tick)
            .or_default()
            .push(s);
    }

    // Install the ghost-tier handle mappings: the applied
    // placements a reshipped `ConfigureGhost { ghost: PendingInScheduled }`
    // needs to resolve locally. Track the resync tick as the apply tick so the
    // normal `gc_handle_mappings` sweep reclaims them.
    for (handle, mappings) in spatial.ghost_handle_mappings {
        sim_state
            .requests
            .ghost_handle_mappings
            .insert(handle, mappings);
        sim_state
            .requests
            .ghost_handle_mapping_apply_ticks
            .insert(handle, spatial.at_tick);
    }

    // Install handle mappings (terminal Applied entries for
    // pre-snapshot handles referenced by cross-batch refs).
    for (handle, mappings) in bundle.handle_id_mappings {
        sim_state.requests.handle_mappings.insert(handle, mappings);
    }

    // Own-op accept acks rehydrated for in-window-accepted requests
    // (empty on the common path where no own op was accepted mid-resync).
    outputs
}

/// Drains every deferred bundle whose `at_tick` matches
/// `universe.current_tick()` and applies it. Called after the sim
/// phase advances the universe via `handle_tick_sim_phase_inner` so
/// catch-up drains of subscribe-driven resyncs install the new
/// world's bundle exactly when its `at_tick` arrives. Idempotent: if
/// no deferred bundle matches the current tick, this is a no-op.
///
/// Multiple bundles can share an `at_tick` if the server-side
/// subscribe-driven resync ships more than one world (today: at most
/// one, but the `Vec` shape is forward-compatible).
#[doc(hidden)]
pub fn apply_deferred_world_bundles_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    // Threaded for the
    // `apply_spatial_world_bundle`/`queue_cancel` reached via
    // `apply_world_snapshot_bundle_immediate_inner`. Named `spatial_sim`
    // (not `spatial`) — the deferred-pair loop binds `spatial`
    // (the `SpatialWorldBundle`).
    spatial_sim: &mut SpatialSim,
) -> Vec<ClientOutput> {
    let current = universe.current_tick();
    let Some(bundles) = sim_state.deferred_world_bundles.remove(&current) else {
        return vec![];
    };
    let mut outputs: Vec<ClientOutput> = Vec::new();
    // Each deferred entry is the
    // `(core, spatial)` pair stashed together in
    // `handle_world_snapshot_bundle_inner`; apply both halves
    // (core-then-spatial inside `apply_world_snapshot_bundle_immediate_inner`).
    for (bundle, spatial) in bundles {
        outputs.extend(apply_world_snapshot_bundle_immediate_inner(
            universe,
            sim_state,
            services,
            spatial_sim,
            bundle,
            spatial,
        ));
    }
    // A deferred bundle just installed (subscribe-driven) `Building`
    // ghost rows whose `add_handle → ghost` linkage is not in the side map (it is
    // learned only from live `GhostCommitting`). Rebuild the index from the
    // installed rows so the handle-match teardown works on the newly-subscribed
    // world.
    rebuild_ghost_add_handles_from_rows(sim_state, spatial_sim);
    // The world's barrier snapshot is now fully installed at `current`. If a
    // subscribe-driven resync stashed a pending completion at this tick, emit
    // it here — after the install effects above are observable — so an
    // embedder-side out-of-band subsystem can align its own mirror at the same
    // barrier. Only subscribe-driven resyncs stash into this set (Full applies
    // its bundles immediately, never deferred), so a hit is always genuinely a
    // subscribe-driven completion.
    if sim_state
        .pending_subscribe_resync_completions
        .remove(&current)
    {
        outputs.push(ClientOutput::ResyncCompleted {
            at_tick: current,
            kind: factory_protocol::ResyncKind::SubscribeDriven,
        });
    }
    outputs
}

/// Rebuilds the client's `ghost_add_handles` index from the canonical `Building`
/// ghost rows. The side map is the handle-match teardown fast path,
/// learned from live `GhostCommitting` and **cleared on full resync** (the
/// `ghost_add_handles.clear()` sites); a resyncing/late-joining client that
/// missed the live `GhostCommitting` for an in-flight build must rebuild the
/// linkage from the installed rows (which carry `add_handle` on the hashed
/// `GhostState::Building`). A full clear-and-rebuild from **all** segments'
/// `Building` rows is complete + idempotent — run it after any resync that
/// installs rows.
fn rebuild_ghost_add_handles_from_rows(sim_state: &mut SimState, spatial: &SpatialSim) {
    sim_state.ghost_add_handles.clear();
    for (add_handle, ghost_id) in spatial.collect_building_ghost_links() {
        sim_state.ghost_add_handles.insert(add_handle, ghost_id);
    }
}

/// Pre-drain half of `ReceiveResyncComplete`, shared by the bare
/// [`NetworkedClient::handle_resync_complete`] and the concurrent wrapper's
/// `ReceiveResyncComplete` arm. Applies the kind-specific universe-tier
/// reconcile, snaps `assigned_worlds`, clears `awaiting_resync`, prepends the
/// `Full` completion barrier, and hands back `(outputs_so_far,
/// buffered_inputs)` — the caller replays the buffered inputs through its own
/// `process` (whose lock cadence differs across the bare/concurrent wrappers),
/// then finishes with [`handle_resync_complete_post_drain_inner`].
///
/// The resync stream ahead of this terminator has already applied
/// universe-tier state (Full only) and per-world state (Full: applied
/// immediately; subscribe-driven: deferred to its `at_tick` via
/// [`apply_deferred_world_bundles_inner`]). Full vs subscribe-driven branching:
///   - **Full**: `apply_universe_context` already advanced
///     `universe.current_tick` to `at_tick`. Every buffered input with
///     effective tick ≤ `at_tick` is redundant (covered by the bundles) and is
///     discarded by the caller's `is_stale_buffered_input` filter — re-queueing
///     a Scheduled whose mutation was already applied or cancelled before
///     `T_snap` would double-apply atop bundle state.
///   - **SubscribeDriven**: do NOT jump `current_tick`. Old-world segments are
///     at the pre-resync cursor and need buffered `ServerTick`s to advance.
///     Scheduled/Cancelled broadcasts for OLD worlds during the resync window
///     are *new* events that must apply (not filtered by `at_tick`); the
///     handler-level dedupe-by-handle catches duplicates. The deferred
///     new-world bundle applies when the universe cursor reaches its `at_tick`.
///
/// Bookkeeping common to both flavors: snap `assigned_worlds` to the wire
/// value, clear `awaiting_resync` so recursive `process()` calls don't
/// re-buffer.
#[doc(hidden)]
pub fn handle_resync_complete_pre_drain_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    at_tick: Ticks,
    assigned_worlds: Vec<WorldId>,
    kind: factory_protocol::ResyncKind,
) -> (Vec<ClientOutput>, std::collections::VecDeque<ClientInput>) {
    match kind {
        factory_protocol::ResyncKind::Full => {
            // Full resync: `apply_universe_context` set `current_tick` to
            // `at_tick`; this assignment is belt-and-suspenders for the case
            // where the server-built context's `current_tick` somehow lags (it
            // shouldn't — both reads come from the same server-side snapshot
            // pass).
            universe.set_current_tick(at_tick);
            sim_state.last_drone_apply_tick = at_tick;
            // Drop any stashed drone bundle — it references pre-resync segment
            // state and the cursor reseed above doesn't clear it. A post-resync
            // `ReceiveTick` would otherwise ingest a pre-resync bundle into the
            // freshly-installed universe. The resync snapshot already reflects
            // authoritative drone state through `at_tick`, so the stash is
            // superseded.
            sim_state.pending_drone_ingest = None;
            sim_state.pending_capacity_updates = None;
            sim_state.pending_supplier_evictions = None;
            // Drop the stale per-tick ghost-event stash and the session-scoped
            // `add_handle → ghost` link map (the mirror's ghost rows + build
            // queue are rebuilt from the resync carriers).
            sim_state.pending_construction_ingest = None;
            sim_state.pending_cargo_dropped = None;
            sim_state.ghost_add_handles.clear();
            sim_state.pending_ghost_mapping_crosscheck.clear();
            // clear the retained universe-mutation queue, then let the
            // buffered-input drain rebuild it from the server's 2N pending
            // replay (REPLACE posture — like every other slice at this seam). A
            // universe op ingested BEFORE AwaitingResync sits in
            // `scheduled_universe_mutations` and nothing else clears it (the
            // world-bundle scrub leaves it alone; `drain_due_scheduled` is
            // range-based); post-resync it would refire against post-snapshot
            // state — an `AddWorld` refire mints a phantom `WorldId` (the
            // context already reflects the server's mint), a
            // cancelled-in-window op fires one the server never applies.
            // Coverage, case by case: ops applied/cancelled ≤ `at_tick` are not
            // replayed and die with the clear; ops pending at `at_tick` are
            // replayed, buffered (kept by `is_stale_buffered_input`, since the
            // server exact-drains every bucket ≤ current before snapshotting so
            // `apply_at_tick > at_tick` holds), and re-ingested into the
            // now-empty queue (handle-dedupe vacuous). Ordering is structural:
            // this Full branch runs BEFORE the buffered take/drain (the
            // `std::mem::take` below), so clear-before-rebuild holds by
            // construction. **Only the scheduled queue is cleared** — the
            // pending-cancel bookkeeping is deliberately kept, because a
            // `cancel_at_tick > at_tick` cancel (buffered or pre-ingested) is
            // load-bearing for killing a replayed (rebuilt) entry at the same
            // tick the server drops its own. Full-only (required, not chosen): a
            // subscribe-driven resync leaves the cursor behind `at_tick`, so
            // retained universe entries are *future* ops both peers still
            // apply — clearing them would itself desync (mirrors
            // `is_stale_buffered_input`'s `SubscribeDriven => false` arm). The
            // other four scheduled tiers (segment / world-power-topology /
            // spatial-segment / ghost) are the *other* flavor of the same
            // REPLACE discipline: they rebuild not from this replay but from
            // the per-world snapshot bundle, so they reconcile at bundle-install
            // (`apply_world_snapshot_bundle_immediate_inner`) instead of here —
            // a world-keyed scrub that drops only the bundle-covered entries
            // (accepted at or before the cut) and reinstalls from the bundle,
            // paired with the accepted-at staleness key in
            // `is_stale_buffered_input` that drops the matching in-window
            // broadcasts. Together those close the in-window cancel leak and the
            // subscribe-driven new-world dup. Two recorded limitations remain
            // (not closed classes): an own op accepted AND terminally resolved
            // inside the window loses its ack (unrecoverable client-side — the
            // resolving broadcasts were pre-cut), and under an unordered
            // transport a post-build broadcast with `accepted == at_tick` can be
            // dropped while absent from the bundle (hash-covered, healed by the
            // next resync).
            sim_state.requests.scheduled_universe_mutations.clear();
            // clear the retained spatial-tier universe-scoped queue too, then
            // let the buffered-input drain rebuild it from the server's
            // full-resync replay (the same REPLACE posture, same reasoning as
            // the universe tier above — an op ingested before AwaitingResync
            // would otherwise refire against post-snapshot state, e.g. an
            // `AddDroneNetwork` minting a phantom id the context already
            // reflects). Full-only: subscribe-driven leaves the cursor behind
            // `at_tick`, so retained entries are future ops both peers still
            // apply.
            sim_state.requests.scheduled_spatial_universe.clear();
            // A Full resync supersedes any in-flight subscribe-driven
            // completion and any still-deferred subscribe-driven world bundle.
            // The Full context/bundles are world-set-authoritative (the D9
            // reconcile drops omitted worlds), so a straddling subscribe-driven
            // payload deferred at some tick is pre-Full state that must not
            // install over the freshly-rebuilt world set. Clearing the bundle
            // map closes a divergence hazard: a subscribe-driven bundle deferred
            // at tick T that straddles a Full resync either installs its stale
            // pre-Full snapshot when the cursor lands exactly on T (via the
            // defensive drain in the post-drain phase) or lingers unmatched
            // forever when the cursor jumps past T. This clear precedes that
            // defensive drain by construction; Full-stream bundles applied
            // immediately (never deferred), so nothing legitimate is dropped.
            sim_state.pending_subscribe_resync_completions.clear();
            sim_state.deferred_world_bundles.clear();
        }
        factory_protocol::ResyncKind::SubscribeDriven => {
            // Subscribe-driven: universe cursor stays where it was. Buffered
            // ticks advance it during the drain. `last_drone_apply_tick` is
            // also untouched — subscribe-driven doesn't reshape universe-tier
            // drone state.
            //
            // The completion barrier fires when this resync's world bundle
            // installs locally, which is deferred until the cursor reaches
            // `at_tick` (`apply_deferred_world_bundles_inner`). Stash the
            // pending completion tick so whichever drain call site installs the
            // bundle at `at_tick` — the tick path or the post-drain defensive
            // drain — emits `ResyncCompleted` at that moment. A set keyed by
            // tick so overlapping subscribe-driven resyncs each fire their own.
            sim_state
                .pending_subscribe_resync_completions
                .insert(at_tick);
        }
    }
    sim_state.assigned_worlds = assigned_worlds;
    sim_state.awaiting_resync = false;

    let buffered = std::mem::take(&mut sim_state.buffered_inputs);
    let mut outputs: Vec<ClientOutput> = Vec::new();
    // Full: emit the completion barrier as the FIRST output, ahead of the
    // buffered-input replay the caller runs. `apply_universe_context` already
    // installed everything and jumped the cursor to `at_tick`, and
    // `is_stale_buffered_input` discards buffered inputs at or before `at_tick`,
    // so every replayed output that follows is genuinely post-barrier.
    // (SubscribeDriven can't emit here — its bundle is deferred; it emits from
    // the drain that installs the bundle.)
    if matches!(kind, factory_protocol::ResyncKind::Full) {
        outputs.push(ClientOutput::ResyncCompleted { at_tick, kind });
    }
    (outputs, buffered)
}

/// Post-drain half of `ReceiveResyncComplete`, shared by the bare
/// [`NetworkedClient::handle_resync_complete`] and the concurrent wrapper's
/// arm. Runs after the caller's buffered-input replay: the defensive
/// deferred-bundle install for the empty-buffer / cursor-already-at-`at_tick`
/// case, the ghost-index rebuild from installed `Building` rows, and the
/// zero-bundle `SubscribeDriven` completion fallback. Paired with
/// [`handle_resync_complete_pre_drain_inner`].
#[doc(hidden)]
pub fn handle_resync_complete_post_drain_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    spatial: &mut SpatialSim,
    at_tick: Ticks,
) -> Vec<ClientOutput> {
    // Defensive: if a deferred bundle's `at_tick` matches the post-drain
    // cursor (e.g. there were no buffered ticks at all), apply it now. The
    // handle_tick path covers in-flight ticks, but the empty-buffer case lands
    // here. (This also emits a stashed `SubscribeDriven` completion when it
    // installs the bundle.)
    let mut outputs = apply_deferred_world_bundles_inner(universe, sim_state, services, spatial);
    // A full resync clears `ghost_add_handles` *after* installing the world
    // rows, and a late-joiner never saw the live `GhostCommitting` for an
    // in-flight build. Rebuild the handle-match teardown index from the
    // installed `Building` rows (which carry `add_handle` on the hashed row), so
    // a ghost whose born-config `Add` is still pending is torn down when that
    // `Add` applies. Idempotent + complete (a full scan of all `Building`
    // rows), covering both full + subscribe-driven resync.
    rebuild_ghost_add_handles_from_rows(sim_state, spatial);
    // Zero-bundle fallback for a subscribe-driven completion: if the resync
    // stream shipped no world bundle at `at_tick`, there is nothing for the
    // deferred-bundle drain to install and thus nothing to wait for — so the
    // completion would never fire from a drain. Emit it now. Only fires when no
    // bundle is deferred at `at_tick` (if one is, the tick-path drain emits when
    // the cursor reaches it) AND `at_tick` is still stashed (the defensive drain
    // above removes it when it installs a bundle; a `Full` resync cleared the
    // set entirely in the pre-drain phase, so `remove` is a no-op there).
    if !sim_state.deferred_world_bundles.contains_key(&at_tick)
        && sim_state
            .pending_subscribe_resync_completions
            .remove(&at_tick)
    {
        outputs.push(ClientOutput::ResyncCompleted {
            at_tick,
            kind: factory_protocol::ResyncKind::SubscribeDriven,
        });
    }
    outputs
}

#[doc(hidden)]
pub fn handle_universe_context_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    spatial: &mut SpatialSim,
    context: UniverseContext,
) -> Vec<ClientOutput> {
    // `assigned_worlds` /
    // `last_drone_apply_tick` live on
    // `SpatialUniverseContext`, not `UniverseContext`; the paired
    // `handle_spatial_universe_context_inner` (the server emits
    // `SendAddonUniverseCtx` immediately before
    // `SendUniverseContext`, so it ran first) already stamped
    // `sim_state.assigned_worlds` / `last_drone_apply_tick`. This
    // applier just consumes the core context.
    //
    // `apply_universe_context` is now authoritative for the world
    // set — it drops every locally-present world the context omits and
    // returns their `RemovedWorldCache`s. A full resync that straddles a
    // `RemoveWorld` apply would otherwise keep a ghost world (the context
    // never used to remove worlds), which — once `AddWorld` lands — silently
    // diverges the deterministic mint from the server. The removed caches
    // are paired below with the addon-side spatial scrub + per-world
    // bookkeeping cleanup.
    let removed_worlds = universe.apply_universe_context(context);
    // Drop any stashed drone bundle — the context apply
    // rebuilt the universe from scratch, so a pre-resync bundle must not
    // ingest into it (same rationale as the overlay/pending clear below
    // and the `ReceiveResyncComplete` Full branch). Covers both the bare
    // and concurrent `ReceiveUniverseContext` paths (both call here).
    sim_state.pending_drone_ingest = None;
    sim_state.pending_capacity_updates = None;
    sim_state.pending_supplier_evictions = None;
    // Drop the stale per-tick ghost-event stash and the
    // session-scoped `add_handle → ghost` link map (the mirror's ghost
    // rows + build queue are rebuilt from the resync carriers).
    sim_state.pending_construction_ingest = None;
    // Drop the stale per-tick cargo-drop notification stash too.
    sim_state.pending_cargo_dropped = None;
    sim_state.ghost_add_handles.clear();
    sim_state.pending_ghost_mapping_crosscheck.clear();
    // Wholesale-clear overlay + pending constructions on a
    // full-resync context apply. The applier rebuilt the universe's
    // world set from scratch; every in-flight prediction was made
    // against the pre-apply state and is now stale. Per-world bundle
    // applies that follow re-establish each subscribed world's data,
    // but entries for worlds that were dropped from `assigned_worlds`
    // (or whose segments don't appear in any incoming bundle) would
    // otherwise persist as dangling references.
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        pending_ghost_constructions,
    } = services.split_overlay_and_pending_mut();
    overlay.clear();
    pending_constructions.clear();
    pending_removals.clear();
    // Wholesale-clear ghost-placement placeholders too.
    pending_ghost_constructions.clear();

    // pairing: per world dropped by the world-set reconcile above,
    // scrub the addon-side spatial state + the per-world client bookkeeping.
    // Core already dropped each world's half in `apply_universe_context`, so
    // call the addon-side-only scrub — NOT `spatial.remove_world_cache`,
    // which would re-call `core.remove_world_cache`, get `None`, and skip the
    // entire scrub (the "must not re-drop core" pitfall). `on_world_removed_inner`
    // then scrubs the scheduled queues / handle mappings / per-segment caches
    // the wholesale overlay/pending clear above doesn't reach (those are
    // segment-keyed, not covered by the blanket clears). Idempotent w.r.t. the
    // overlay/pending it re-touches.
    let mut outputs: Vec<ClientOutput> = Vec::new();
    for removed in removed_worlds {
        spatial.scrub_removed_world_addon_state(removed.world_id, &removed);
        outputs.extend(on_world_removed_inner(sim_state, services, removed));
    }

    info!(
        "Applied UniverseContext (tick={}, assigned_worlds={})",
        universe.current_tick(),
        sim_state.assigned_worlds.len()
    );
    outputs
}

/// Free-fn body for
/// [`ClientInput::ReceiveAddonUniverseContext`]. Applies the
/// drone/spatial universe-tier sibling via
/// [`SpatialSim::apply_spatial_universe_context`] and mirrors the two
/// client-only fields (`assigned_worlds`, `last_drone_apply_tick`)
/// that live on the spatial half. The server emits the spatial
/// half immediately before the core half, so this runs first; the
/// two appliers touch disjoint `Universe` fields (order immaterial).
/// Takes no `services` handle — the overlay/pending wholesale-clear
/// stays with the core `handle_universe_context_inner`.
#[doc(hidden)]
pub fn handle_spatial_universe_context_inner(
    // `apply_spatial_universe_context`
    // lives on `SpatialSim` and is the only would-be `universe.*` use
    // in this body, so the `universe` param is unused — bound as
    // `_universe` to keep the signature/arg-order stable for the
    // listen-host / concurrent wrappers without a dead-code warning.
    _universe: &mut Universe,
    sim_state: &mut SimState,
    // Named `spatial_sim` (not `spatial`) because the wire context
    // param already binds `spatial`.
    spatial_sim: &mut SpatialSim,
    mut spatial: SpatialUniverseContext,
) -> Vec<ClientOutput> {
    // Move the two client-only fields out before
    // `apply_spatial_universe_context` consumes the rest; the applier
    // never reads them.
    let assigned = std::mem::take(&mut spatial.assigned_worlds);
    let last_drone_apply_tick = spatial.last_drone_apply_tick;
    spatial_sim.apply_spatial_universe_context(spatial);
    sim_state.assigned_worlds = assigned;
    sim_state.last_drone_apply_tick = last_drone_apply_tick;
    // Drop any stashed drone bundle alongside the cursor
    // reseed — it references pre-resync state. Covers both the bare and
    // concurrent `ReceiveAddonUniverseContext` paths (both call here).
    sim_state.pending_drone_ingest = None;
    sim_state.pending_capacity_updates = None;
    sim_state.pending_supplier_evictions = None;
    // Drop the stale per-tick ghost-event stash and the
    // session-scoped `add_handle → ghost` link map (the mirror's ghost
    // rows + build queue are rebuilt from the resync carriers).
    sim_state.pending_construction_ingest = None;
    // Drop the stale per-tick cargo-drop notification stash too.
    sim_state.pending_cargo_dropped = None;
    sim_state.ghost_add_handles.clear();
    sim_state.pending_ghost_mapping_crosscheck.clear();
    vec![]
}

/// Free-fn body for [`ClientInput::ReceiveWorldSubscribed`]. Adds the
/// new world to the local universe (with placeholder coords; a
/// follow-up `ReceiveWorldSnapshot` from the subscribe-driven resync
/// stream overwrites with real state) and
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
/// further `RequestResync` outputs until the snapshot lands.
#[doc(hidden)]
pub fn handle_world_subscribed_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    ack: WorldSubscribed,
) -> Vec<ClientOutput> {
    universe.ensure_world(ack.world_id, factory_spatial::WorldCoords::default());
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
        // Subscribe-driven resync. Server sees
        // `world_subset = Some(vec![ack.world_id])`, skips
        // `SendUniverseContext`, and ships only this world's bundle
        // before terminating with `ResyncComplete`.
        return vec![ClientOutput::RequestResync {
            at_tick: universe.current_tick(),
            local_checksum: None,
            world_subset: Some(vec![ack.world_id]),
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

/// Free-fn body for [`ClientInput::ReceiveWorldUnsubscribed`].
/// Drops the world from the local universe entirely via
/// [`SpatialSim::remove_world_cache`] — which wraps core's
/// `Universe::remove_world_cache` and additionally scrubs the mirror's
/// drone-network caches and the surviving segments' replicated
/// demand-gen caches, so the removed world's suppliers don't linger in
/// the mirror until the next full resync — then runs
/// [`on_world_removed_inner`] to scrub every client-side bookkeeping
/// slice (scheduled mutations, handle mappings, overlay, pending
/// constructions, services caches, `assigned_worlds`). Re-subscribing
/// later resyncs from scratch via the per-world snapshot path.
///
/// Mirrors the `UniverseOp::RemoveWorld` apply path's mode branch: a
/// self-authoritative (non-mirror) client — e.g. a standalone test
/// client fed this message through `process` — runs the station-removal
/// cascade first (flight cleanup + cancel emission), so
/// `remove_world_cache`'s post-cascade `scrubbed == 0` invariant holds;
/// a mirror skips the cascade (it emits no cancel ops — it applies the
/// server's wire cancels) and runs only the cancel-free
/// `remove_world_cache` scrub. In normal operation only mirrors receive
/// `WorldUnsubscribed`.
///
/// Idempotent: an `Unsubscribed` ack for a world that's already gone
/// locally is a true no-op. This covers the flow where
/// `UniverseOp::RemoveWorld` already applied the cleanup during the
/// same-tick `ReceiveTick` (via `apply_scheduled_universe_mutations_impl`,
/// whose `apply_universe_op` runs the same `spatial.remove_world_cache`
/// scrub before `on_world_removed_inner`); the subsequent
/// `WorldUnsubscribed` message finds the world already gone
/// (`remove_world_cache` returns `None`) and has nothing left to scrub.
#[doc(hidden)]
pub fn handle_world_unsubscribed_inner(
    universe: &mut Universe,
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    spatial: &mut SpatialSim,
    ack: WorldUnsubscribed,
) -> Vec<ClientOutput> {
    // Self-authoritative (non-mirror) clients run the station-removal
    // cascade BEFORE the scrub, exactly as the `UniverseOp::RemoveWorld`
    // apply path does (see `apply_universe_op`), so the cascade clears
    // the network-cache entries the scrub would otherwise find and
    // `remove_world_cache`'s `scrubbed == 0` server-side assert holds. A
    // mirror skips this (no local cancel emission).
    if !spatial.is_client_mirror() {
        spatial.cascade_drone_state_for_removed_world(universe, ack.world_id);
    }
    let outputs = match spatial.remove_world_cache(universe, ack.world_id) {
        Some(removed) => on_world_removed_inner(sim_state, services, removed),
        None => {
            // Idempotent: the apply path already ran the scrub +
            // `on_world_removed_inner`, or the client was never
            // subscribed to this world. Nothing to scrub.
            vec![]
        }
    };
    info!(
        "Client unsubscribed from world {:?} (request_id={:?})",
        ack.world_id, ack.request_id
    );
    outputs
}

/// Client-side bookkeeping cleanup for a world that just
/// left the local universe. Shared between user-initiated unsubscribe
/// (via [`handle_world_unsubscribed_inner`]) and server-driven world
/// destruction (the `UniverseOp::RemoveWorld` apply
/// path). Caller is responsible for calling
/// [`Universe::remove_world_cache`] first and passing the returned
/// `RemovedWorldCache` here.
///
/// Drops, in order:
/// 1. `sim_state.assigned_worlds` membership for the removed world.
/// 2. `sim_state.requests.scheduled_mutations` entries whose target
///    segment was in the removed world.
/// 3. `sim_state.requests.scheduled_power_topology` entries whose
///    `world_id` is the removed world.
/// 3b. `sim_state.requests.scheduled_spatial` entries whose target
///    segment was in the removed world (segment-keyed, like item 2).
/// 4. `sim_state.requests.handle_mappings` (and parallel
///    `handle_mapping_apply_ticks`) entries whose scope is the
///    removed world (Segment in our segments, or World with our
///    world_id; Universe entries are world-irrelevant and stay).
/// 5. `services.overlay` entries for the removed world's segments.
/// 6. `services.pending_constructions` (and the world-keyed
///    `pending_ghost_constructions` + `scheduled_ghost` queue) entries for
///    the removed world.
/// 7. Per-segment `ClientServices` caches (factory / belt / storage /
///    station / etc.) for every removed segment.
///
/// Does NOT touch `scheduled_universe_mutations` /
/// `scheduled_spatial_universe` (universe-scoped) or `request_to_handle`
/// (the `request_id → handle` forward index — cleaned up at
/// apply / cancel / reject time by the mutation pumps, not by any liveness
/// sweep; the `gc_handle_mappings` sweep operates on `handle_mappings`, a
/// different map).
#[doc(hidden)]
pub fn on_world_removed_inner(
    sim_state: &mut SimState,
    services: &mut crate::services::ClientServices,
    removed: factory_core::world::RemovedWorldCache,
) -> Vec<ClientOutput> {
    let world_id = removed.world_id;
    let removed_segments: std::collections::BTreeSet<SegmentId> =
        removed.segments.iter().copied().collect();

    // 1. assigned_worlds membership.
    sim_state.assigned_worlds.retain(|w| *w != world_id);

    // 2. scheduled_mutations — segment-keyed, filter by membership.
    let mut empty_segment_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_mutations.iter_mut() {
        entries.retain(|m| !removed_segments.contains(&m.segment_id));
        if entries.is_empty() {
            empty_segment_ticks.push(*tick);
        }
    }
    for tick in empty_segment_ticks {
        sim_state.requests.scheduled_mutations.remove(&tick);
    }

    // 3. scheduled_power_topology — world-keyed.
    let mut empty_world_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_power_topology.iter_mut() {
        entries.retain(|r| r.world_id != world_id);
        if entries.is_empty() {
            empty_world_ticks.push(*tick);
        }
    }
    for tick in empty_world_ticks {
        sim_state.requests.scheduled_power_topology.remove(&tick);
    }

    // 3b. scheduled_spatial — segment-keyed, filter via the removed
    // segments set.
    let mut empty_spatial_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_spatial.iter_mut() {
        entries.retain(|m| !removed_segments.contains(&m.segment_id));
        if entries.is_empty() {
            empty_spatial_ticks.push(*tick);
        }
    }
    for tick in empty_spatial_ticks {
        sim_state.requests.scheduled_spatial.remove(&tick);
    }

    // 3c. scheduled_ghost — world-keyed. The removed world's
    // pending ghost mutations would otherwise stay queued; their apply
    // no-ops (WorldMissing) but dropping them here keeps the queue tight and
    // mirrors the spatial sibling above.
    let mut empty_ghost_ticks: Vec<Ticks> = Vec::new();
    for (tick, entries) in sim_state.requests.scheduled_ghost.iter_mut() {
        entries.retain(|m| m.world_id != world_id);
        if entries.is_empty() {
            empty_ghost_ticks.push(*tick);
        }
    }
    for tick in empty_ghost_ticks {
        sim_state.requests.scheduled_ghost.remove(&tick);
    }

    // 4. handle_mappings + parallel apply-tick index.
    let stale_handles: Vec<factory_protocol::ScheduledMutationHandle> = sim_state
        .requests
        .handle_mappings
        .iter()
        .filter_map(|(handle, m)| match m {
            factory_protocol::AppliedMappings::Segment { segment_id, .. }
                if removed_segments.contains(segment_id) =>
            {
                Some(*handle)
            }
            factory_protocol::AppliedMappings::World { world_id: wid, .. } if *wid == world_id => {
                Some(*handle)
            }
            _ => None,
        })
        .collect();
    for h in &stale_handles {
        sim_state.requests.handle_mappings.remove(h);
        sim_state.requests.handle_mapping_apply_ticks.remove(h);
    }

    // 5 + 6. Overlay + the captured-intent registries — drop entries
    // targeting any segment in the removed world.
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        pending_ghost_constructions,
    } = services.split_overlay_and_pending_mut();
    overlay.drop_for_segments(&removed_segments);
    pending_constructions.drop_for_segments(&removed_segments);
    pending_removals.drop_for_segments(&removed_segments);
    // Drop ghost placeholders for the removed world's segments.
    pending_ghost_constructions.drop_for_segments(&removed_segments);

    // 7. Per-segment caches inside ClientServices.
    for seg_id in &removed.segments {
        services.remove_segment(*seg_id);
    }

    vec![]
}

/// Diagnostic warn for a scheduled entry that arrives at or after its own
/// `apply_at_tick`. The mutation pumps drain at `current_tick + 1`, so an
/// entry whose `apply_at_tick <= current_tick` at ingest can no longer be
/// applied on its intended tick: it lands in an already-past bin and the
/// drain applies it late (see [`mutation_pump::drain_due_scheduled`]'s
/// stale-bin warn), diverging this world's checksum until the next
/// resync. The usual cause is the `min_apply_latency` floor being
/// under-provisioned for this client's real RTT (or a transient RTT
/// spike, or a post-resync subscribe-driven replay of an entry that would
/// apply late anyway). Log-only — the ingest still queues the entry
/// exactly as before; this only makes the failure mode legible to an
/// operator instead of surfacing solely as a churn of resyncs.
///
/// The boundary is `<=`, not `<`: an arrival at exactly `current_tick + 1`
/// is on time (that is the tick the pumps drain), so it does not warn.
fn warn_if_scheduled_late(family: &str, apply_at_tick: Ticks, current_tick: Ticks) {
    if apply_at_tick <= current_tick {
        warn!(
            "Scheduled {family} arrived at/after its apply tick \
             (apply_at_tick={apply_at_tick}, current_tick={current_tick}): the \
             min_apply_latency floor is under-provisioned for this client's RTT \
             (or an RTT spike / post-resync replay). It will apply late and \
             desync this world until the next checksum-driven resync.",
        );
    }
}

/// Free-fn body of [`NetworkedClient::handle_segment_mutation_scheduled`].
/// Sim-only — touches `sim_state.requests` only.
#[doc(hidden)]
pub fn handle_segment_mutation_scheduled_inner(
    sim_state: &mut SimState,
    registries: &mut OverlayRegistries,
    scheduled: SegmentMutationScheduled,
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        // Ghost placeholders rebind in the ghost-family handler.
        pending_ghost_constructions: _,
    } = registries;
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("segment mutation", apply_at_tick, current_tick);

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
        // And the twin pending-removal registry.
        pending_removals.rebind_to_handle(request_id, handle);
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
    registries: &mut OverlayRegistries,
    rejected: SegmentMutationRejected,
) -> Vec<ClientOutput> {
    let OverlayRegistries {
        overlay,
        pending_constructions,
        pending_removals,
        // Ghost placeholders drop in the ghost-family handler.
        pending_ghost_constructions: _,
    } = registries;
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
    // teardown is silent here. A future pass may want per-op signals if a
    // rejection mid-batch leaves some ops applied and some not — out
    // of scope today since the wire schedule-time reject takes the
    // whole batch.
    let _dropped = overlay.drop_request(request_id);
    // Same teardown for the pending-construction registry — embedder
    // sees the entry leave the query and stops drawing the placeholder.
    let _dropped_constructions = pending_constructions.drop_request(request_id);
    // And the twin pending-removal registry — the teardown affordance
    // reverts (the entity stays).
    let _dropped_removals = pending_removals.drop_request(request_id);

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
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("power-topology mutation", apply_at_tick, current_tick);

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

/// Free-fn body for
/// [`ClientInput::ReceiveUniverseMutationScheduled`].
///
/// Queues the entry by `apply_at_tick` so the client's mutation pump
/// drains it deterministically at the matching local tick. Universe ops
/// are server-origin only — there is no originator-ack path, so this
/// handler produces no [`ClientOutput`]. Idempotent: a re-delivered
/// entry with the same handle is skipped (handle-based dedupe matches
/// the segment / power-topology sibling pattern).
#[doc(hidden)]
pub fn handle_universe_mutation_scheduled_inner(
    sim_state: &mut SimState,
    scheduled: factory_protocol::mutation::UniverseMutationScheduled,
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("universe mutation", apply_at_tick, current_tick);
    let already_queued = sim_state
        .requests
        .scheduled_universe_mutations
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_universe_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }
    vec![]
}

/// Free-fn body for the spatial-tier universe-scoped scheduled broadcast
/// — a `SpatialAddonScheduled::Universe` frame arriving via
/// [`ClientInput::ReceiveAddonScheduled`].
///
/// Sibling of [`handle_universe_mutation_scheduled_inner`] for the spatial tier:
/// server-origin (no originator ack ⇒ no [`ClientOutput`]), handle-deduped at
/// ingest (a re-delivered entry — e.g. an op that rode both the buffered stream
/// and the full-resync replay — is skipped), late-warn as the **sixth**
/// scheduled family. The entry drains at its `apply_at_tick` via
/// [`crate::mutation_pump::apply_scheduled_spatial_universe_mutations_impl`].
#[doc(hidden)]
pub fn handle_spatial_universe_mutation_scheduled_inner(
    sim_state: &mut SimState,
    scheduled: factory_drone::mutation::SpatialUniverseMutationScheduled,
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("spatial-universe mutation", apply_at_tick, current_tick);
    let already_queued = sim_state
        .requests
        .scheduled_spatial_universe
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_spatial_universe
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }
    vec![]
}

/// Free-fn body for
/// [`ClientInput::ReceiveUniverseMutationApplied`].
///
/// Today's applied broadcast carries only the handle + `apply_at_tick`
/// (no id mappings — none of today's universe ops mint wire-visible
/// ids; see [`factory_protocol::mutation::UniverseOp`]). The local
/// apply happens at the mutation pump's drain at the same tick; the
/// wire broadcast acts as a sanity-check beacon. Produces no
/// [`ClientOutput`].
#[doc(hidden)]
pub fn handle_universe_mutation_applied_inner(
    _sim_state: &mut SimState,
    _applied: factory_protocol::mutation::AppliedUniverseMutation,
) -> Vec<ClientOutput> {
    vec![]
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

/// Free-fn body of
/// [`NetworkedClient::handle_spatial_segment_mutation_scheduled`].
/// Sim-only — touches `sim_state.requests` only.
///
/// Mirrors [`handle_segment_mutation_scheduled_inner`] for the spatial
/// wire family but with two simplifications:
/// 1. No overlay rebind — spatial wire ops (SetStationDroneCount) are
///    not overlay-predicted; the cache-refresh on local apply uses the
///    `mark_stations_dirty_batch` cross-crate seam.
/// 2. No pending-construction rebind — spatial wire ops are not
///    construction-related.
#[doc(hidden)]
pub fn handle_spatial_segment_mutation_scheduled_inner(
    sim_state: &mut SimState,
    scheduled: factory_drone::mutation::SpatialSegmentMutationScheduled,
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("spatial-segment mutation", apply_at_tick, current_tick);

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
        .scheduled_spatial
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_spatial
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }

    if is_ours {
        vec![ClientOutput::SpatialMutationAccepted {
            request_id,
            apply_at_tick,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of
/// [`NetworkedClient::handle_spatial_mutation_rejected`].
/// Sim-only — touches `sim_state.requests` only.
///
/// Mirrors [`handle_segment_mutation_rejected_inner`] but without the
/// overlay / pending-construction teardown (spatial wire ops are not
/// overlay-predicted). Drains both `pending` and `request_to_handle`
/// for the same two-arrival-shape reason described in the segment-
/// family handler.
#[doc(hidden)]
pub fn handle_spatial_mutation_rejected_inner(
    sim_state: &mut SimState,
    rejected: factory_drone::mutation::SpatialSegmentMutationRejected,
) -> Vec<ClientOutput> {
    let request_id = rejected.request_id;
    let was_ours = sim_state.requests.pending.remove(&request_id).is_some()
        | sim_state
            .requests
            .request_to_handle
            .remove(&request_id)
            .is_some();
    if was_ours {
        vec![ClientOutput::SpatialMutationRejected {
            request_id,
            error: rejected.error,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of
/// [`NetworkedClient::handle_ghost_mutation_scheduled`].
/// Sim + registries — touches `sim_state.requests` and the
/// `pending_ghost_constructions` registry.
///
/// Mirrors [`handle_spatial_segment_mutation_scheduled_inner`] but, like
/// the segment family, rebinds the eager placeholder registry: the
/// ghost-place `PendingConstruction`s pushed at submit time
/// ([`crate::WorldMutator::request_ghost_mutations`]) with `handle: None`
/// get the server-allocated handle here so the later handle-match
/// teardown (`SpatialTick.ghost_mutations_applied`) can find them.
#[doc(hidden)]
pub fn handle_ghost_mutation_scheduled_inner(
    sim_state: &mut SimState,
    registries: &mut OverlayRegistries,
    scheduled: factory_drone::mutation::GhostMutationScheduled,
    current_tick: Ticks,
) -> Vec<ClientOutput> {
    let request_id = scheduled.request_id;
    let apply_at_tick = scheduled.apply_at_tick;
    let handle = scheduled.handle;
    warn_if_scheduled_late("ghost mutation", apply_at_tick, current_tick);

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
        // Bind the server-allocated handle onto the eager placeholders so
        // the apply-time `drop_by_handle` can find them.
        registries
            .pending_ghost_constructions
            .rebind_to_handle(request_id, handle);
    }

    // Deduplicate by handle (unique across families/origins).
    let already_queued = sim_state
        .requests
        .scheduled_ghost
        .values()
        .any(|v| v.iter().any(|m| m.handle == handle));
    if !already_queued {
        sim_state
            .requests
            .scheduled_ghost
            .entry(apply_at_tick)
            .or_default()
            .push(scheduled);
    }

    if is_ours {
        vec![ClientOutput::GhostMutationAccepted {
            request_id,
            apply_at_tick,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of
/// [`NetworkedClient::handle_ghost_mutation_rejected`].
/// Sim + registries.
///
/// Mirrors [`handle_spatial_mutation_rejected_inner`] PLUS the eager
/// placeholder teardown: a schedule-time ghost reject drops the
/// `pending_ghost_constructions` entries for the request so the embedder
/// stops drawing the placeholder. Drains both `pending` and
/// `request_to_handle` for the same two-arrival-shape reason the segment
/// family documents.
#[doc(hidden)]
pub fn handle_ghost_mutation_rejected_inner(
    sim_state: &mut SimState,
    registries: &mut OverlayRegistries,
    rejected: factory_drone::mutation::GhostMutationRejected,
) -> Vec<ClientOutput> {
    let request_id = rejected.request_id;
    let was_ours = sim_state.requests.pending.remove(&request_id).is_some()
        | sim_state
            .requests
            .request_to_handle
            .remove(&request_id)
            .is_some();
    // Drop the eager placeholders for this request unconditionally (cheap;
    // no-op if the reject is for a request we don't recognize).
    let _dropped = registries
        .pending_ghost_constructions
        .drop_request(request_id);
    if was_ours {
        vec![ClientOutput::GhostMutationRejected {
            request_id,
            error: rejected.error,
        }]
    } else {
        vec![]
    }
}

/// Free-fn body of [`NetworkedClient::handle_cancelled`].
///
/// **Queue, don't apply.** The cancel takes effect at the
/// server-stamped [`Cancelled::cancel_at_tick`] on every participant's
/// local clock; this handler does not touch the scheduled queues,
/// overlay, or pending-construction registry — those drain later via
/// [`drain_pending_cancellations_sim_inner`] (queue removal) and
/// [`drain_pending_cancellations_post_sync_inner`] (overlay /
/// pending-construction teardown). Synchronizes cancellation visuals
/// across clients with different RTTs.
#[doc(hidden)]
pub fn handle_cancelled_inner(
    sim_state: &mut SimState,
    _registries: &mut OverlayRegistries,
    msg: Cancelled,
) -> Vec<ClientOutput> {
    sim_state
        .pending_cancellations
        .entry(msg.cancel_at_tick)
        .or_default()
        .push((msg.handle, msg.reason));
    vec![]
}

/// Drain cancellations whose `cancel_at_tick` matches the
/// upcoming apply tick (= `current_tick + 1`). Removes the matching
/// handle from every scheduled queue (segment, power-topology,
/// universe-tier, spatial-segment, ghost); returns the drained (handle,
/// reason) pairs so the post-sync phase can run overlay + pending-
/// construction teardown and emit [`ClientOutput::Cancelled`] events.
///
/// **Adding a new handle family**: every queue that `tick_sim` drives
/// through an apply pass must have a matching scan block here, or
/// `BroadcastCancelled` for that family silently falls through to the
/// unknown-handle arm and the local apply runs against state the
/// server already dropped (a permanent lockstep desync). This has
/// bitten before — `scheduled_spatial` was added without updating
/// this function, exactly that desync.
///
/// Runs as the *first* step of the sim phase so cancelled entries are
/// gone before the mutation drains. Mirrors the server-side semantic
/// where `cancel_scheduled` synchronously drops the queue entry on
/// the cancel call and the broadcast tells clients to do the same at
/// the stamped tick.
#[doc(hidden)]
pub fn drain_pending_cancellations_sim_inner(
    sim_state: &mut SimState,
    apply_tick: Ticks,
) -> Vec<(ScheduledMutationHandle, CancellationReason)> {
    let mut drained: Vec<(ScheduledMutationHandle, CancellationReason)> = Vec::new();
    // Range-drain (..=apply_tick) so a Cancelled whose `cancel_at_tick`
    // arrived in the past (post-resync replay, or under wire latency
    // ≥ 1 tick when the server stamped `cancel_at_tick` ahead of the
    // client's clock) still fires. Mirrors the `drain_due_scheduled`
    // pattern in mutation_pump.rs.
    let due_ticks: Vec<Ticks> = sim_state
        .pending_cancellations
        .range(..=apply_tick)
        .map(|(&t, _)| t)
        .collect();
    let mut queued: Vec<(ScheduledMutationHandle, CancellationReason)> = Vec::new();
    for t in due_ticks {
        if let Some(v) = sim_state.pending_cancellations.remove(&t) {
            if t < apply_tick {
                tracing::warn!(
                    "Client draining stale cancellation planted at tick {t} (now applying at {apply_tick}); \
                     likely a snapshot-rehydration or wire-latency race",
                );
            }
            queued.extend(v);
        }
    }
    if queued.is_empty() {
        return drained;
    }
    for (handle, reason) in queued {
        // Drop the request_id → handle mapping so `cancel(request_id)`
        // reports `UnknownRequestId` for an entry that's terminally
        // cancelled.
        sim_state
            .requests
            .request_to_handle
            .retain(|_, h| *h != handle);

        // Drop any construction handle-match linkage for this terminally
        // cancelled handle. The `add_handle → ghost` entry is normally
        // removed when the born-config `Add` applies (the handle-match teardown),
        // but a cancelled `Add` — the cancel-of-committed-`Add`, or an
        // apply-failed `Add` whose world/segment was removed while `Building` —
        // never applies, so that teardown never fires. Drop it here, symmetric
        // with the server bridge (Part C + the dead-segment retain). Keyed by
        // the handle (== `add_handle`); idempotent and a no-op for non-ghost
        // handles.
        sim_state.ghost_add_handles.remove(&handle);

        // Remove from the segment-scheduled queue.
        let mutation_tick =
            sim_state
                .requests
                .scheduled_mutations
                .iter()
                .find_map(|(tick, entries)| {
                    entries.iter().any(|m| m.handle == handle).then_some(*tick)
                });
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
            drained.push((handle, reason));
            continue;
        }

        // Remove from the power-topology queue.
        let power_tick =
            sim_state
                .requests
                .scheduled_power_topology
                .iter()
                .find_map(|(tick, entries)| {
                    entries.iter().any(|r| r.handle == handle).then_some(*tick)
                });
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
            drained.push((handle, reason));
            continue;
        }

        // Scan universe-tier queue.
        let universe_tick = sim_state
            .requests
            .scheduled_universe_mutations
            .iter()
            .find_map(|(tick, entries)| {
                entries.iter().any(|m| m.handle == handle).then_some(*tick)
            });
        if let Some(tick) = universe_tick {
            let entries = sim_state
                .requests
                .scheduled_universe_mutations
                .get_mut(&tick)
                .unwrap();
            entries.retain(|m| m.handle != handle);
            if entries.is_empty() {
                sim_state
                    .requests
                    .scheduled_universe_mutations
                    .remove(&tick);
            }
            drained.push((handle, reason));
            continue;
        }

        // Scan spatial-segment queue. Without
        // this block a `BroadcastCancelled` for a
        // `SpatialSegmentOp::SetStationDroneCount` falls through to
        // the unknown-handle arm below, leaving the entry in
        // `scheduled_spatial` to apply at `apply_at_tick` on the
        // client while the server has already dropped it — silent
        // server/client desync.
        let spatial_tick =
            sim_state
                .requests
                .scheduled_spatial
                .iter()
                .find_map(|(tick, entries)| {
                    entries.iter().any(|m| m.handle == handle).then_some(*tick)
                });
        if let Some(tick) = spatial_tick {
            let entries = sim_state.requests.scheduled_spatial.get_mut(&tick).unwrap();
            entries.retain(|m| m.handle != handle);
            if entries.is_empty() {
                sim_state.requests.scheduled_spatial.remove(&tick);
            }
            drained.push((handle, reason));
            continue;
        }

        // Scan the ghost queue. Same contract as the
        // spatial-segment block above: `scheduled_ghost` is a fifth
        // client-side queue driven through an apply pass
        // (`apply_scheduled_ghost_mutations_impl` in `tick_sim`). Without
        // this block a server-initiated `BroadcastCancelled` for a ghost
        // handle (reachable via disconnect-cleanup / GC / world-
        // removal cascade) falls through to the unknown-handle arm, leaving
        // the entry in `scheduled_ghost` to apply at `apply_at_tick` on the
        // client while the server already dropped it — silent server/client
        // lockstep desync.
        let ghost_tick = sim_state
            .requests
            .scheduled_ghost
            .iter()
            .find_map(|(tick, entries)| {
                entries.iter().any(|m| m.handle == handle).then_some(*tick)
            });
        if let Some(tick) = ghost_tick {
            let entries = sim_state.requests.scheduled_ghost.get_mut(&tick).unwrap();
            entries.retain(|m| m.handle != handle);
            if entries.is_empty() {
                sim_state.requests.scheduled_ghost.remove(&tick);
            }
            drained.push((handle, reason));
            continue;
        }

        // Scan the spatial-tier universe-scoped queue. Same contract
        // as the ghost / spatial-segment blocks: `scheduled_spatial_universe` is
        // a sixth client-side queue driven through an apply pass
        // (`apply_scheduled_spatial_universe_mutations_impl` in `tick_sim`).
        // Without this block a server-initiated `BroadcastCancelled` for a
        // spatial-universe handle (a `cancel_scheduled` of an in-flight
        // drone-network op) falls through to the unknown-handle arm, leaving the
        // entry to apply on the client while the server already dropped it —
        // silent lockstep desync.
        let spatial_universe_tick = sim_state
            .requests
            .scheduled_spatial_universe
            .iter()
            .find_map(|(tick, entries)| {
                entries.iter().any(|m| m.handle == handle).then_some(*tick)
            });
        if let Some(tick) = spatial_universe_tick {
            let entries = sim_state
                .requests
                .scheduled_spatial_universe
                .get_mut(&tick)
                .unwrap();
            entries.retain(|m| m.handle != handle);
            if entries.is_empty() {
                sim_state.requests.scheduled_spatial_universe.remove(&tick);
            }
            drained.push((handle, reason));
            continue;
        }

        // Handle wasn't in any queue (joined after schedule, already
        // applied, or duplicate cancel). For `ApplyFailed` still
        // surface the event to the game layer — the local apply
        // already ran, but the signal is useful for desync
        // diagnostics and debug breadcrumbs. For explicit cancels
        // (ServerRequested / ClientRequested) drop silently since
        // the queue entry is gone and the game layer has nothing
        // to tear down.
        if matches!(reason, CancellationReason::ApplyFailed) {
            drained.push((handle, reason));
        } else {
            tracing::debug!(
                "Received Cancelled for unknown handle {:?} (reason {:?})",
                handle,
                reason
            );
        }
    }
    drained
}

/// Post-sync teardown of the cancellations drained from the
/// sim phase. Runs overlay / pending-construction teardown for each
/// drained handle and produces [`ClientOutput::Cancelled`] events.
/// Split from the sim-phase drain so the brief services-write window
/// remains a separate phase from the long sim phase.
#[doc(hidden)]
pub fn drain_pending_cancellations_post_sync_inner(
    overlay: &mut crate::overlay::OverlayService,
    pending_constructions: &mut crate::pending_constructions::PendingConstructions,
    pending_removals: &mut crate::pending_removals::PendingRemovals,
    pending_ghost_constructions: &mut crate::pending_constructions::PendingConstructions,
    drained: Vec<(ScheduledMutationHandle, CancellationReason)>,
) -> Vec<ClientOutput> {
    let mut outputs = Vec::with_capacity(drained.len());
    for (handle, reason) in drained {
        let _dropped = overlay.drop_by_handle(handle);
        let _dropped_constructions = pending_constructions.drop_by_handle(handle);
        let _dropped_removals = pending_removals.drop_by_handle(handle);
        // A cancelled scheduled ghost tears its eager placeholder
        // down here (handle-match), symmetric with `pending_constructions` — no
        // AppliedGhostMutation arrives for a cancelled placement.
        let _dropped_ghosts = pending_ghost_constructions.drop_by_handle(handle);
        outputs.push(ClientOutput::Cancelled { handle, reason });
    }
    outputs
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
    // The ghost-tier mapping mirror is per-session too.
    sim_state.requests.ghost_handle_mappings.clear();
    sim_state.requests.ghost_handle_mapping_apply_ticks.clear();
    // Drop any stashed drone bundle — it is per-session
    // state referencing the disconnecting session's universe. A disconnect
    // can land between a `ReceiveAddonTick` (stash) and its paired
    // `ReceiveTick` (consume); without this, the stale bundle would be
    // consumed against the next session's state after reconnect, or leak
    // forever if the client never runs again. (The resync clears alone
    // miss the disconnect/welcome session
    // boundary; `handle_welcome_inner` also clears defensively.)
    sim_state.pending_drone_ingest = None;
    sim_state.pending_capacity_updates = None;
    sim_state.pending_supplier_evictions = None;
    // Drop the stale per-tick ghost-event stash and the
    // session-scoped `add_handle → ghost` link map (the mirror's ghost
    // rows + build queue are rebuilt from the resync carriers).
    sim_state.pending_construction_ingest = None;
    // Drop the stale per-tick cargo-drop notification stash too.
    sim_state.pending_cargo_dropped = None;
    sim_state.ghost_add_handles.clear();
    sim_state.pending_ghost_mapping_crosscheck.clear();
    // Drop any pending subscribe-driven resync completion — the deferred
    // bundle it waits on is per-session and won't survive the reconnect.
    sim_state.pending_subscribe_resync_completions.clear();
    vec![]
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

#[cfg(test)]
mod world_removal_tests {
    use super::*;
    use factory_core::world::{RemovedWorldCache, WorldIdMappings};
    use factory_protocol::mutation::SegmentIdMappings;
    use factory_protocol::{AppliedMappings, ScheduledMutationHandle};
    use factory_types::{SegmentId, WorldId};

    /// residual: now that the client power-topology pump indexes
    /// `AppliedMappings::World` entries (see the sibling
    /// `mutation_pump::power_topology_pump_indexes_world_tier_handle_mappings`),
    /// the `RemoveWorld` cleanup arm in [`on_world_removed_inner`] that
    /// scrubs world-tier handle-index entries is finally reachable — it was
    /// dead code while no world entry was ever inserted. This drives that
    /// arm: the removed world's world-tier entry is dropped while a sibling
    /// world's entry and an unrelated segment entry survive (world-selective,
    /// no over-scrub).
    #[test]
    fn remove_world_scrubs_world_tier_handle_mappings() {
        let mut client = NetworkedClient::new();

        let removed_world = WorldId(3);
        let other_world = WorldId(4);
        let survivor_segment = SegmentId::new(9, 0);

        let removed_handle = ScheduledMutationHandle::new(1, 100);
        let other_world_handle = ScheduledMutationHandle::new(1, 101);
        let segment_handle = ScheduledMutationHandle::new(1, 102);

        {
            let hm = &mut client.sim_state.requests.handle_mappings;
            hm.insert(
                removed_handle,
                AppliedMappings::World {
                    world_id: removed_world,
                    mappings: WorldIdMappings::default(),
                },
            );
            hm.insert(
                other_world_handle,
                AppliedMappings::World {
                    world_id: other_world,
                    mappings: WorldIdMappings::default(),
                },
            );
            hm.insert(
                segment_handle,
                AppliedMappings::Segment {
                    segment_id: survivor_segment,
                    mappings: SegmentIdMappings::default(),
                },
            );
        }
        {
            let at = &mut client.sim_state.requests.handle_mapping_apply_ticks;
            at.insert(removed_handle, 50);
            at.insert(other_world_handle, 50);
            at.insert(segment_handle, 50);
        }

        // Empty `segments`: the world-tier scrub is independent of segment
        // membership, so isolating the World arm here also leaves the
        // Segment decoy untouched (it isn't listed for removal).
        let removed = RemovedWorldCache {
            world_id: removed_world,
            segments: Vec::new(),
        };
        let _ = on_world_removed_inner(&mut client.sim_state, &mut client.services, removed);

        let hm = &client.sim_state.requests.handle_mappings;
        assert!(
            !hm.contains_key(&removed_handle),
            "the removed world's world-tier entry must be scrubbed (the revived arm)",
        );
        assert!(
            hm.contains_key(&other_world_handle),
            "a sibling world's world-tier entry must survive (world-selective)",
        );
        assert!(
            hm.contains_key(&segment_handle),
            "an unrelated segment entry must survive",
        );

        let at = &client.sim_state.requests.handle_mapping_apply_ticks;
        assert!(
            !at.contains_key(&removed_handle),
            "parallel apply-tick index scrubbed too"
        );
        assert!(at.contains_key(&other_world_handle));
        assert!(at.contains_key(&segment_handle));
    }
}

#[cfg(test)]
mod world_lifecycle_144_tests {
    //! client mechanism: the D9 world-set reconcile pairing at the
    //! full-resync context-apply seam + the D10 retained-universe-queue
    //! clear-and-rebuild at `ResyncComplete { Full }`.
    use super::*;
    use factory_core::world::Universe;
    use factory_protocol::mutation::{UniverseMutationScheduled, UniverseOp};
    use factory_protocol::{CancellationReason, Cancelled, ResyncKind, ScheduledMutationHandle};
    use factory_spatial::WorldCoords;

    fn h(seq: u32) -> ScheduledMutationHandle {
        ScheduledMutationHandle::new(1, seq)
    }

    fn add_world_op() -> UniverseOp {
        UniverseOp::AddWorld {
            coords: WorldCoords::default(),
        }
    }

    /// The handles currently sitting in the retained universe-mutation queue,
    /// flattened in (tick, insertion) order.
    fn universe_queue_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_universe_mutations
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }

    fn push_retained(
        client: &mut NetworkedClient,
        handle: ScheduledMutationHandle,
        apply_at_tick: Ticks,
    ) {
        client
            .sim_state
            .requests
            .scheduled_universe_mutations
            .entry(apply_at_tick)
            .or_default()
            .push(UniverseMutationScheduled {
                handle,
                apply_at_tick,
                op: add_world_op(),
            });
    }

    fn resync_complete_full(at_tick: Ticks) -> ClientInput {
        ClientInput::ReceiveResyncComplete {
            at_tick,
            worlds: vec![],
            assigned_worlds: vec![],
            kind: ResyncKind::Full,
        }
    }

    // ---- D10 ----------------------------------------------------------------

    #[test]
    fn full_resync_clears_retained_universe_queue() {
        // A universe op ingested before AwaitingResync sits in the retained
        // queue; a full resync clears it (D10). Non-vacuous: without the clear
        // it would refire post-install and mint a phantom world.
        let mut client = NetworkedClient::new();
        push_retained(&mut client, h(200), 5);
        assert_eq!(universe_queue_handles(&client), vec![h(200)]);

        let _ = client.process(resync_complete_full(10));

        assert!(
            universe_queue_handles(&client).is_empty(),
            "D10: the retained universe queue is cleared at full resync"
        );
    }

    #[test]
    fn subscribe_driven_resync_keeps_retained_universe_queue() {
        // D10 is Full-only (required, not chosen): under a subscribe-driven
        // resync the cursor stays behind `at_tick`, so retained universe
        // entries are FUTURE ops both peers still apply — clearing would
        // itself desync.
        let mut client = NetworkedClient::new();
        push_retained(&mut client, h(200), 5);

        let _ = client.process(ClientInput::ReceiveResyncComplete {
            at_tick: 10,
            worlds: vec![],
            assigned_worlds: vec![],
            kind: ResyncKind::SubscribeDriven,
        });

        assert_eq!(
            universe_queue_handles(&client),
            vec![h(200)],
            "subscribe-driven keeps the retained queue (Full-only clear)"
        );
    }

    #[test]
    fn full_resync_rebuilds_universe_queue_from_replay() {
        // Clear-then-rebuild: a stale retained entry (apply ≤ at_tick) dies
        // with the clear; a server-replayed still-pending entry (apply >
        // at_tick), buffered during AwaitingResync, re-ingests into the empty
        // queue. Non-vacuous: without the clear the queue would hold BOTH.
        let mut client = NetworkedClient::new();
        push_retained(&mut client, h(200), 5); // stale retained
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveUniverseMutationScheduled(
                UniverseMutationScheduled {
                    handle: h(201),
                    apply_at_tick: 15, // > at_tick → kept by is_stale_buffered_input
                    op: add_world_op(),
                },
            ));

        let _ = client.process(resync_complete_full(10));

        assert_eq!(
            universe_queue_handles(&client),
            vec![h(201)],
            "cleared then rebuilt from the replay only"
        );
    }

    #[test]
    fn full_resync_cancel_leak_entry_dies_with_clear() {
        // The cancel-leak case: an op ingested pre-resync (apply >
        // at_tick) cancelled in the `cancel_at_tick <= T_snap < apply` window.
        // The client's buffered `Cancelled` is stale-discarded and the op is
        // absent from the replay (server dropped it) — nothing rebuilds it, so
        // the clear must be what kills it. Non-vacuous: without the clear the
        // retained entry survives (the stale cancel is discarded before it can
        // remove it) and refires.
        let mut client = NetworkedClient::new();
        push_retained(&mut client, h(200), 15); // pre-ingested, apply > at_tick
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(200),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 8, // <= at_tick → stale-discarded
            }));

        let _ = client.process(resync_complete_full(10));

        assert!(
            universe_queue_handles(&client).is_empty(),
            "D10: the cancel-leak entry dies with the clear and is not rebuilt"
        );
    }

    #[test]
    fn full_resync_kept_cancel_survives_clear_and_kills_rebuilt_entry() {
        // Scheduled-only-clear pin: the clear is the SCHEDULED queue only — the
        // pending-cancel bookkeeping (`pending_cancellations`) is deliberately
        // kept. A kept (`cancel_at_tick > at_tick`) cancel therefore survives
        // the clear and, once the rebuilt (replayed) entry re-ingests, kills it
        // at its apply tick. (Client cancels are deferred to
        // `pending_cancellations` and applied by the sim-phase drain, not
        // immediately.)
        let mut client = NetworkedClient::new();
        push_retained(&mut client, h(200), 15); // cleared by D10
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveUniverseMutationScheduled(
                UniverseMutationScheduled {
                    handle: h(200),
                    apply_at_tick: 15,
                    op: add_world_op(),
                },
            ));
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(200),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 12, // > at_tick → kept, deferred to pending_cancellations
            }));

        let _ = client.process(resync_complete_full(10));

        // The replay rebuilt the entry; the kept cancel survived the
        // scheduled-only clear (it lives in `pending_cancellations`).
        assert_eq!(
            universe_queue_handles(&client),
            vec![h(200)],
            "replay rebuilt the entry into the cleared queue"
        );
        let kept = client
            .sim_state
            .pending_cancellations
            .get(&12)
            .map(|v| v.iter().any(|(hd, _)| *hd == h(200)))
            .unwrap_or(false);
        assert!(
            kept,
            "the kept cancel survived the scheduled-only clear (pending_cancellations intact)"
        );

        // Draining the cancel at its tick kills the rebuilt entry.
        let _ = drain_pending_cancellations_sim_inner(&mut client.sim_state, 12);
        assert!(
            universe_queue_handles(&client).is_empty(),
            "the kept cancel killed the rebuilt entry at its apply tick"
        );
    }

    // ---- D9 -----------------------------------------------------------------

    #[test]
    fn full_resync_context_apply_drops_omitted_world() {
        // The D9 client pairing: a full-resync context that omits a
        // locally-held world drops it from the mirror (the straddle-ghost
        // fix). Empty worlds exercise the reconcile + the addon-side scrub
        // (segment list empty → a clean no-op) without segment fixtures.
        let mut client = NetworkedClient::new();

        // Install a 2-world universe via a context.
        let mut src = Universe::new_sequential();
        let wa = src.add_world(WorldCoords::default());
        let wb = src.add_world(WorldCoords::new(1, 0, 0));
        let _ = client.process(ClientInput::ReceiveUniverseContext {
            context: Box::new(src.universe_context_snapshot()),
        });
        assert!(client.universe().world(wa).is_some());
        assert!(client.universe().world(wb).is_some());

        // A later context omits wb (as if the server removed it in-window).
        let mut src2 = Universe::new_sequential();
        let _wa2 = src2.add_world(WorldCoords::default()); // only wa
        let _ = client.process(ClientInput::ReceiveUniverseContext {
            context: Box::new(src2.universe_context_snapshot()),
        });

        assert!(client.universe().world(wa).is_some(), "wa kept");
        assert!(
            client.universe().world(wb).is_none(),
            "D9: the omitted world is dropped from the client mirror (no ghost)"
        );
    }
}

#[cfg(test)]
mod resync_refire_232_tests {
    //! Full-resync reconciliation for the four **bundle-rebuilt** scheduled
    //! tiers (segment / world-power-topology / spatial-segment / ghost). Pins:
    //! the accepted-at staleness key that closes the in-window cancel leak
    //! (D1), the accepted-at install-scrub cutoff + segment-key completion
    //! (D2), and the own-op ack rehydrate at bundle install (D1a). The
    //! replay-rebuilt universe tiers are covered by `world_lifecycle_144_tests`
    //! (unchanged here).
    use super::*;
    use factory_addon_types::encode_addon_frame;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_drone::mutation::{
        GhostMutationScheduled, SpatialAddonScheduled, SpatialSegmentMutationScheduled,
        SpatialUniverseMutationScheduled, SpatialUniverseOp,
    };
    use factory_drone::{ConstructionFlightArrays, TransportCostConfig};
    use factory_protocol::WorldSnapshotBundle;
    use factory_protocol::{
        CancellationReason, Cancelled, ResyncKind, ScheduledMutationHandle, ScheduledMutationOrigin,
    };
    use factory_spatial::WorldCoords;
    use factory_types::{ClientId, SegmentId, Ticks, WorldId};

    fn h(seq: u32) -> ScheduledMutationHandle {
        ScheduledMutationHandle::new(1, seq)
    }

    fn resync_complete_full(at_tick: Ticks) -> ClientInput {
        ClientInput::ReceiveResyncComplete {
            at_tick,
            worlds: vec![],
            assigned_worlds: vec![],
            kind: ResyncKind::Full,
        }
    }

    // -- Synthetic wire builders (empty ops — these entries are queued /
    //    scrubbed, never applied, so the op payload is irrelevant). --

    fn seg_sched(
        request_id: u64,
        handle: ScheduledMutationHandle,
        segment_id: SegmentId,
        accepted_at_tick: Ticks,
        apply_at_tick: Ticks,
        origin: ScheduledMutationOrigin,
    ) -> SegmentMutationScheduled {
        SegmentMutationScheduled {
            request_id,
            handle,
            origin,
            segment_id,
            operations: vec![],
            reconfig_rejected: vec![],
            accepted_at_tick,
            apply_at_tick,
        }
    }

    fn world_sched(
        request_id: u64,
        handle: ScheduledMutationHandle,
        world_id: WorldId,
        accepted_at_tick: Ticks,
        apply_at_tick: Ticks,
        origin: ScheduledMutationOrigin,
    ) -> WorldMutationScheduled {
        WorldMutationScheduled {
            request_id,
            handle,
            origin,
            world_id,
            ops: vec![],
            accepted_at_tick,
            apply_at_tick,
        }
    }

    fn spatial_seg_sched(
        request_id: u64,
        handle: ScheduledMutationHandle,
        segment_id: SegmentId,
        accepted_at_tick: Ticks,
        apply_at_tick: Ticks,
        origin: ScheduledMutationOrigin,
    ) -> SpatialSegmentMutationScheduled {
        SpatialSegmentMutationScheduled {
            request_id,
            handle,
            origin,
            segment_id,
            operations: vec![],
            accepted_at_tick,
            apply_at_tick,
        }
    }

    fn ghost_sched(
        request_id: u64,
        handle: ScheduledMutationHandle,
        world_id: WorldId,
        accepted_at_tick: Ticks,
        apply_at_tick: Ticks,
        origin: ScheduledMutationOrigin,
    ) -> GhostMutationScheduled {
        GhostMutationScheduled {
            request_id,
            handle,
            origin,
            world_id,
            operations: vec![],
            accepted_at_tick,
            apply_at_tick,
        }
    }

    fn addon_input(scheduled: SpatialAddonScheduled) -> ClientInput {
        ClientInput::ReceiveAddonScheduled {
            tag: SPATIAL_ADDON_TAG,
            payload: encode_addon_frame(&scheduled),
        }
    }

    // -- Queue-handle collectors. --

    fn seg_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_mutations
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }
    fn world_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_power_topology
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }
    fn spatial_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_spatial
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }
    fn ghost_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_ghost
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }
    fn spatial_universe_handles(client: &NetworkedClient) -> Vec<ScheduledMutationHandle> {
        client
            .sim_state
            .requests
            .scheduled_spatial_universe
            .values()
            .flat_map(|v| v.iter().map(|m| m.handle))
            .collect()
    }
    fn count_handle(handles: &[ScheduledMutationHandle], target: ScheduledMutationHandle) -> usize {
        handles.iter().filter(|&&x| x == target).count()
    }

    fn push_seg(client: &mut NetworkedClient, s: SegmentMutationScheduled) {
        client
            .sim_state
            .requests
            .scheduled_mutations
            .entry(s.apply_at_tick)
            .or_default()
            .push(s);
    }
    fn push_ghost(client: &mut NetworkedClient, g: GhostMutationScheduled) {
        client
            .sim_state
            .requests
            .scheduled_ghost
            .entry(g.apply_at_tick)
            .or_default()
            .push(g);
    }

    // -- Bundle scaffolding (real segments extracted from a source universe;
    //    the client mirror installs them via the REPLACE path). --

    fn src_world_with_segment() -> (Universe, WorldId, SegmentId) {
        let mut src = Universe::new_sequential();
        let w = src.add_world(WorldCoords::default());
        let seg = SegmentBuilder::new().build_for_world(&src, w);
        let s = src.add_segment(w, seg).unwrap();
        (src, w, s)
    }

    fn bundle_from(
        src: &Universe,
        w: WorldId,
        at_tick: Ticks,
        pending_segment_mutations: Vec<SegmentMutationScheduled>,
    ) -> WorldSnapshotBundle {
        let world = src.world_snapshot(w).unwrap();
        let segments = src
            .segment_to_world()
            .iter()
            .filter(|(_, wid)| **wid == w)
            .map(|(id, _)| (*id, src.segment(*id).unwrap().lock().unwrap().clone()))
            .collect();
        WorldSnapshotBundle {
            world_id: w,
            world,
            segments,
            at_tick,
            pending_segment_mutations,
            pending_world_mutations: vec![],
            handle_id_mappings: vec![],
        }
    }

    fn empty_spatial(w: WorldId, at_tick: Ticks) -> SpatialWorldBundle {
        SpatialWorldBundle {
            world_id: w,
            at_tick,
            active_flights_touching_world: vec![],
            pending_demand_expired_applies_touching_world: vec![],
            segment_spatial_touching_world: vec![],
            pending_spatial_segment_mutations: vec![],
            construction_build_queue: vec![],
            construction_depot: None,
            construction_flights: ConstructionFlightArrays::default(),
            construction_build_time: 0,
            construction_transport_cost: None,
            pending_ghost_mutations: vec![],
            ghost_handle_mappings: vec![],
        }
    }

    fn install_bundle(
        client: &mut NetworkedClient,
        bundle: WorldSnapshotBundle,
        spatial: SpatialWorldBundle,
    ) -> Vec<ClientOutput> {
        apply_world_snapshot_bundle_immediate_inner(
            client.host.universe_mut(),
            &mut client.sim_state,
            &mut client.services,
            &mut client.spatial,
            bundle,
            spatial,
        )
    }

    // ---- 1. In-window cancel leak, per tier ×4 (the headline) --------------
    // A scheduled op accepted (accepted <= at_tick) AND cancelled (cancel_at <=
    // at_tick) inside the awaiting window: both broadcasts buffer, the resync
    // bundle omits the op (the server dropped it), and the accepted-at
    // staleness key drops the buffered Scheduled so it never re-ingests → the
    // op does not refire. Non-vacuous: reverting the key to apply-at keeps the
    // Scheduled (apply > at_tick) while its Cancelled (cancel_at <= at_tick) is
    // still dropped → the leak.

    #[test]
    fn in_window_cancel_leak_segment_tier() {
        let mut client = NetworkedClient::new();
        let seg = SegmentId::new(3, 0);
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveSegmentMutationScheduled(seg_sched(
                0,
                h(300),
                seg,
                5,
                15,
                ScheduledMutationOrigin::Server,
            )));
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(300),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 5,
            }));

        let _ = client.process(resync_complete_full(10));

        assert!(
            seg_handles(&client).is_empty(),
            "segment: in-window accepted+cancelled op must not re-ingest"
        );
    }

    #[test]
    fn in_window_cancel_leak_world_tier() {
        let mut client = NetworkedClient::new();
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveWorldMutationScheduled(world_sched(
                0,
                h(301),
                WorldId(2),
                5,
                15,
                ScheduledMutationOrigin::Server,
            )));
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(301),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 5,
            }));

        let _ = client.process(resync_complete_full(10));

        assert!(
            world_handles(&client).is_empty(),
            "world-power-topology: in-window accepted+cancelled op must not re-ingest"
        );
    }

    #[test]
    fn in_window_cancel_leak_spatial_segment_tier() {
        let mut client = NetworkedClient::new();
        let seg = SegmentId::new(3, 0);
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(addon_input(SpatialAddonScheduled::Segment(
                spatial_seg_sched(0, h(302), seg, 5, 15, ScheduledMutationOrigin::Server),
            )));
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(302),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 5,
            }));

        let _ = client.process(resync_complete_full(10));

        assert!(
            spatial_handles(&client).is_empty(),
            "spatial-segment: in-window accepted+cancelled op must not re-ingest"
        );
    }

    #[test]
    fn in_window_cancel_leak_ghost_tier() {
        let mut client = NetworkedClient::new();
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(addon_input(SpatialAddonScheduled::Ghost(ghost_sched(
                0,
                h(303),
                WorldId(2),
                5,
                15,
                ScheduledMutationOrigin::Server,
            ))));
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveCancelled(Cancelled {
                handle: h(303),
                reason: CancellationReason::ServerRequested,
                cancel_at_tick: 5,
            }));

        let _ = client.process(resync_complete_full(10));

        assert!(
            ghost_handles(&client).is_empty(),
            "ghost: in-window accepted+cancelled op must not re-ingest"
        );
    }

    // ---- 4. Boundary: accepted == at_tick is bundle-covered (drops) --------

    #[test]
    fn boundary_accepted_equal_at_tick_dropped() {
        // Documents the `<=` (not `<`) boundary: an entry accepted exactly at
        // the cut is bundle-covered and dropped. Non-vacuous: the apply-at key
        // (apply=20 > 10) would keep it.
        let mut client = NetworkedClient::new();
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveSegmentMutationScheduled(seg_sched(
                0,
                h(310),
                SegmentId::new(3, 0),
                10,
                20,
                ScheduledMutationOrigin::Server,
            )));

        let _ = client.process(resync_complete_full(10));

        assert!(
            seg_handles(&client).is_empty(),
            "accepted == at_tick is bundle-covered and dropped"
        );
    }

    // ---- 5. Replay-rebuilt spatial-universe arm still keys on apply-at ------

    #[test]
    fn full_resync_keeps_spatial_universe_broadcast_via_apply_at_key() {
        // The arm-aware staleness helper's Universe arm keeps the apply-at key
        // (replay-rebuilt tier): a buffered spatial-universe broadcast with
        // apply > at_tick is KEPT and re-ingested — the D10/#145 replay, the
        // spatial-universe sibling of the core tier `world_lifecycle_144_tests`
        // pins.
        let mut client = NetworkedClient::new();
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(addon_input(SpatialAddonScheduled::Universe(
                SpatialUniverseMutationScheduled {
                    handle: h(320),
                    apply_at_tick: 15,
                    op: SpatialUniverseOp::AddTransportCostConfig {
                        config: TransportCostConfig::default(),
                    },
                },
            )));

        let _ = client.process(resync_complete_full(10));

        assert_eq!(
            spatial_universe_handles(&client),
            vec![h(320)],
            "spatial-universe broadcast (apply > at_tick) is kept (replay-rebuilt)"
        );
    }

    // ---- 6. Subscribe-driven new-world dup (D2 segment-key completion) ------

    #[test]
    fn subscribe_driven_new_world_scheduled_dedup_at_install() {
        // A Scheduled for the new world's segment, queued before the deferred
        // install (kept by the SubscribeDriven arm), must be scrubbed at
        // install even though `world_for_segment` still returns None (segment
        // not installed yet) — else the dedup-free install push duplicates the
        // handle. Non-vacuous: reverting the predicate to bare
        // `world_for_segment` retains the local copy → two copies.
        let (src, w, s) = src_world_with_segment();
        let mut client = NetworkedClient::new();
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        push_seg(
            &mut client,
            seg_sched(0, h(330), s, 5, 15, ScheduledMutationOrigin::Server),
        );

        let bundle = bundle_from(
            &src,
            w,
            10,
            vec![seg_sched(
                0,
                h(330),
                s,
                5,
                15,
                ScheduledMutationOrigin::Server,
            )],
        );
        let _ = install_bundle(&mut client, bundle, empty_spatial(w, 10));

        assert_eq!(
            count_handle(&seg_handles(&client), h(330)),
            1,
            "exactly one queue copy post-install (scrub dropped the local, bundle reinstalled)"
        );
    }

    // ---- 2. Post-cut acceptance survives the deferred install (D2 cutoff) ---

    #[test]
    fn post_cut_acceptance_survives_deferred_install() {
        // A Scheduled accepted AFTER the cut (accepted > at_tick), ingested
        // before the deferred install, must survive the install scrub — the
        // bundle (built at the cut) cannot contain it, yet the server applies
        // it. Non-vacuous: dropping the accepted-at cutoff scrubs it (in-world
        // via the bundle segment) and it is lost.
        let (src, w, s) = src_world_with_segment();
        let mut client = NetworkedClient::new();
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        push_seg(
            &mut client,
            seg_sched(0, h(340), s, 12, 20, ScheduledMutationOrigin::Server),
        );

        // Bundle installs segment s but does NOT carry h(340).
        let bundle = bundle_from(&src, w, 10, vec![]);
        let _ = install_bundle(&mut client, bundle, empty_spatial(w, 10));

        assert_eq!(
            count_handle(&seg_handles(&client), h(340)),
            1,
            "post-cut acceptance survives the scrub (cutoff retains accepted-after-cut)"
        );
    }

    // ---- 3. Existing-scrub baseline pins (reship ⇒ single copy) ------------

    #[test]
    fn full_resync_reshipped_segment_not_double_applied() {
        // Full path (world_for_segment-keyed): a pre-cut retained segment entry
        // the bundle reships is scrubbed then reinstalled → exactly one copy.
        let mut client = NetworkedClient::new();
        let w = client.host.universe_mut().add_world(WorldCoords::default());
        let seg = SegmentBuilder::new().build_for_world(client.universe(), w);
        let s = client.host.universe_mut().add_segment(w, seg).unwrap();

        push_seg(
            &mut client,
            seg_sched(0, h(350), s, 5, 15, ScheduledMutationOrigin::Server),
        );

        // Reship the segment + the op from the client's own universe.
        let bundle = bundle_from(
            client.universe(),
            w,
            10,
            vec![seg_sched(
                0,
                h(350),
                s,
                5,
                15,
                ScheduledMutationOrigin::Server,
            )],
        );
        let _ = install_bundle(&mut client, bundle, empty_spatial(w, 10));

        assert_eq!(
            count_handle(&seg_handles(&client), h(350)),
            1,
            "reshipped segment entry is scrubbed then reinstalled — no double-apply"
        );
    }

    #[test]
    fn full_resync_reshipped_ghost_not_double_applied() {
        // Ghost tier (world_id-keyed): a pre-cut ghost op the client already
        // queued, reshipped by the bundle, is scrubbed then reinstalled →
        // exactly one copy (the double-apply the ghost scrub prevents).
        let (src, w, _s) = src_world_with_segment();
        let mut client = NetworkedClient::new();
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        push_ghost(
            &mut client,
            ghost_sched(0, h(360), w, 5, 15, ScheduledMutationOrigin::Server),
        );

        let bundle = bundle_from(&src, w, 10, vec![]);
        let mut spatial = empty_spatial(w, 10);
        spatial.pending_ghost_mutations = vec![ghost_sched(
            0,
            h(360),
            w,
            5,
            15,
            ScheduledMutationOrigin::Server,
        )];
        let _ = install_bundle(&mut client, bundle, spatial);

        assert_eq!(
            count_handle(&ghost_handles(&client), h(360)),
            1,
            "reshipped ghost op is scrubbed then reinstalled — no double-apply"
        );
    }

    // ---- 7. Own-op ack rehydrate at bundle install (D1a) -------------------

    #[test]
    fn own_op_ack_rehydrated_at_bundle_install() {
        // An own request accepted INSIDE the resync window: its accept
        // broadcast was dropped by the accepted-at staleness filter, so
        // `pending` still holds it and no ack ran. The bundle reships it → the
        // install rehydrates the ack. Non-vacuous: dropping the rehydrate
        // leaves `pending` populated, emits no ack, and cancel fails.
        let (src, w, s) = src_world_with_segment();
        let mut client = NetworkedClient::new();
        client.sim_state.my_client_id = Some(ClientId(7));
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        let request_id = 500u64;
        // The pending entry the dropped accept broadcast would have removed.
        client.sim_state.requests.pending.insert(request_id, 5);

        let bundle = bundle_from(
            &src,
            w,
            10,
            vec![seg_sched(
                request_id,
                h(370),
                s,
                5,
                15,
                ScheduledMutationOrigin::Client(ClientId(7)),
            )],
        );
        let outputs = install_bundle(&mut client, bundle, empty_spatial(w, 10));

        // 1. exactly one accept ack for the in-window own op.
        let ack_count = outputs
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    ClientOutput::SegmentMutationAccepted { request_id: r, apply_at_tick }
                        if *r == request_id && *apply_at_tick == 15
                )
            })
            .count();
        assert_eq!(ack_count, 1, "one SegmentMutationAccepted rehydrated");

        // 2. pending cleared for the request.
        assert!(
            !client.sim_state.requests.pending.contains_key(&request_id),
            "pending cleared by the rehydrate"
        );

        // 3. request_to_handle bound so cancel-by-request-id can resolve.
        assert_eq!(
            client.sim_state.requests.request_to_handle.get(&request_id),
            Some(&h(370)),
            "the server-allocated handle is bound to our request_id"
        );

        // 4. cancel(request_id) resolves the handle post-resync.
        let cancel = client.world_mut(w).unwrap().mutations().cancel(request_id);
        match cancel {
            Ok(outs) => assert!(
                outs.iter().any(|o| matches!(
                    o,
                    ClientOutput::SendCancelScheduledMutation(c) if c.handle == h(370)
                )),
                "cancel emits the wire envelope for the rehydrated handle"
            ),
            other => panic!("expected Ok cancel of the rehydrated handle, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod resync_completion_output_tests {
    //! The `ClientOutput::ResyncCompleted` barrier signal an embedder-side
    //! out-of-band subsystem aligns its own mirror against. Pins the per-kind
    //! emission timing: `Full` prepends (ahead of the buffered-input replay);
    //! `SubscribeDriven` emits anchored to the deferred world bundle installing
    //! at its `at_tick` — never before the install, usually a later tick batch,
    //! but landing at the tail of the `ReceiveResyncComplete` batch in the
    //! same-batch (defensive drain, test 4) and zero-bundle (fallback, test 6)
    //! cases. Tests 3 and 5 are the regression pins for the two hazards the
    //! emission timing guards against: a completion firing before its
    //! SubscribeDriven world installs, and a straddling stale bundle installing
    //! over post-Full state. Tests 7 and 8 pin the concurrent-wrapper path.
    use super::*;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_drone::ConstructionFlightArrays;
    use factory_protocol::{ResyncKind, ScheduledMutationOrigin, WorldSnapshotBundle};
    use factory_spatial::WorldCoords;
    use factory_types::{ClientId, SegmentId, Ticks, WorldId};

    /// A source universe with `w = WorldId(0)` carrying `n` segments — the
    /// authoritative state a bundle reships into the client mirror (REPLACE).
    fn src_world_with_segments(n: usize) -> (Universe, WorldId) {
        let mut src = Universe::new_sequential();
        let w = src.add_world(WorldCoords::default());
        for _ in 0..n {
            let seg = SegmentBuilder::new().build_for_world(&src, w);
            src.add_segment(w, seg).unwrap();
        }
        (src, w)
    }

    fn bundle_for(src: &Universe, w: WorldId, at_tick: Ticks) -> WorldSnapshotBundle {
        let world = src.world_snapshot(w).unwrap();
        let segments = src
            .segment_to_world()
            .iter()
            .filter(|(_, wid)| **wid == w)
            .map(|(id, _)| (*id, src.segment(*id).unwrap().lock().unwrap().clone()))
            .collect();
        WorldSnapshotBundle {
            world_id: w,
            world,
            segments,
            at_tick,
            pending_segment_mutations: vec![],
            pending_world_mutations: vec![],
            handle_id_mappings: vec![],
        }
    }

    fn empty_spatial(w: WorldId, at_tick: Ticks) -> SpatialWorldBundle {
        SpatialWorldBundle {
            world_id: w,
            at_tick,
            active_flights_touching_world: vec![],
            pending_demand_expired_applies_touching_world: vec![],
            segment_spatial_touching_world: vec![],
            pending_spatial_segment_mutations: vec![],
            construction_build_queue: vec![],
            construction_depot: None,
            construction_flights: ConstructionFlightArrays::default(),
            construction_build_time: 0,
            construction_transport_cost: None,
            pending_ghost_mutations: vec![],
            ghost_handle_mappings: vec![],
        }
    }

    fn resync_complete(at_tick: Ticks, kind: ResyncKind, w: WorldId) -> ClientInput {
        ClientInput::ReceiveResyncComplete {
            at_tick,
            worlds: vec![w],
            assigned_worlds: vec![w],
            kind,
        }
    }

    fn segment_count_for_world(client: &NetworkedClient, w: WorldId) -> usize {
        client
            .universe()
            .segment_to_world()
            .iter()
            .filter(|(_, wid)| **wid == w)
            .count()
    }

    fn is_completed(o: &ClientOutput, want_at: Ticks, want_kind: ResyncKind) -> bool {
        matches!(
            o,
            ClientOutput::ResyncCompleted { at_tick, kind }
                if *at_tick == want_at && *kind == want_kind
        )
    }

    // ---- 1. Full resync emits the completion barrier ------------------------

    #[test]
    fn full_resync_emits_completion_first() {
        // A `Full` `ReceiveResyncComplete` emits `ResyncCompleted { Full }` as
        // the first output of the batch (the universe/bundles already installed
        // and jumped the cursor to `at_tick` before this terminator).
        let mut client = NetworkedClient::new();
        let outputs = client.process(resync_complete(10, ResyncKind::Full, WorldId(0)));

        assert!(
            is_completed(&outputs[0], 10, ResyncKind::Full),
            "the first output is ResyncCompleted {{ Full, at_tick: 10 }}, got {:?}",
            outputs.first()
        );
    }

    // ---- 2. Full ordering is a prepend, non-vacuous -------------------------

    #[test]
    fn full_resync_completion_precedes_replayed_output() {
        // A buffered own-op broadcast that survives `is_stale_buffered_input`
        // (accepted > at_tick) provably produces a `SegmentMutationAccepted` on
        // replay. The completion barrier must PRECEDE it in the batch — this
        // fails if the emission is appended instead of prepended.
        let mut client = NetworkedClient::new();
        client.sim_state.my_client_id = Some(ClientId(7));
        let request_id = 500u64;
        // The pending entry the (dropped) accept broadcast would have removed;
        // its presence makes the replayed broadcast emit our accept ack.
        client.sim_state.requests.pending.insert(request_id, 5);
        client.sim_state.awaiting_resync = true;
        client
            .sim_state
            .buffered_inputs
            .push_back(ClientInput::ReceiveSegmentMutationScheduled(
                SegmentMutationScheduled {
                    request_id,
                    handle: ScheduledMutationHandle::new(1, 400),
                    origin: ScheduledMutationOrigin::Client(ClientId(7)),
                    segment_id: SegmentId::new(3, 0),
                    operations: vec![],
                    reconfig_rejected: vec![],
                    accepted_at_tick: 15, // > at_tick → survives the staleness filter
                    apply_at_tick: 20,
                },
            ));

        let outputs = client.process(resync_complete(10, ResyncKind::Full, WorldId(0)));

        let completion_idx = outputs
            .iter()
            .position(|o| is_completed(o, 10, ResyncKind::Full))
            .expect("ResyncCompleted { Full } present");
        let ack_idx = outputs
            .iter()
            .position(|o| {
                matches!(
                    o,
                    ClientOutput::SegmentMutationAccepted { request_id: r, apply_at_tick }
                        if *r == request_id && *apply_at_tick == 20
                )
            })
            .expect("the replayed broadcast produced a SegmentMutationAccepted");
        assert!(
            completion_idx < ack_idx,
            "the completion barrier precedes the replayed post-barrier output \
             (completion at {completion_idx}, ack at {ack_idx})"
        );
    }

    // ---- 3. SubscribeDriven defers the completion (regression pin) ----------

    #[test]
    fn subscribe_driven_completion_deferred_to_bundle_install() {
        // Regression pin: a subscribe-driven resync whose bundle
        // `at_tick` is ahead of the client cursor must NOT emit the completion
        // in the `ReceiveResyncComplete` batch (the world isn't installed yet);
        // it emits later, from the tick-path drain that installs the bundle at
        // `at_tick`, after the install effects are observable. Fails against a
        // naive unconditional prepend.
        let mut client = NetworkedClient::new();
        let (src, w) = src_world_with_segments(1);
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        // Cursor is behind at_tick (0 < 10); stash the deferred bundle as the
        // subscribe-driven world-snapshot path would.
        client
            .sim_state
            .deferred_world_bundles
            .entry(10)
            .or_default()
            .push((bundle_for(&src, w, 10), empty_spatial(w, 10)));

        let batch = client.process(resync_complete(10, ResyncKind::SubscribeDriven, w));

        assert!(
            !batch
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "the completion is NOT in the ReceiveResyncComplete batch (deferred)"
        );
        assert!(
            client
                .sim_state
                .pending_subscribe_resync_completions
                .contains(&10),
            "the pending completion is stashed, awaiting the deferred install"
        );
        assert_eq!(
            segment_count_for_world(&client, w),
            0,
            "the deferred bundle has not installed yet (cursor behind at_tick)"
        );

        // The universe cursor reaches at_tick; the tick-path drain
        // (`apply_deferred_world_bundles_inner`, called from `handle_tick`)
        // installs the bundle and emits the completion.
        client.host.universe_mut().set_current_tick(10);
        let drained = apply_deferred_world_bundles_inner(
            client.host.universe_mut(),
            &mut client.sim_state,
            &mut client.services,
            &mut client.spatial,
        );

        assert_eq!(
            segment_count_for_world(&client, w),
            1,
            "the deferred bundle installed at at_tick (install effect observable)"
        );
        assert!(
            drained
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "the completion fires from the drain that installed the bundle"
        );
        assert!(
            client
                .sim_state
                .pending_subscribe_resync_completions
                .is_empty(),
            "the pending completion is consumed once emitted"
        );
    }

    // ---- 4. SubscribeDriven same-batch (cursor already at at_tick) ----------

    #[test]
    fn subscribe_driven_completion_same_batch_via_defensive_drain() {
        // Cursor already at at_tick when `ReceiveResyncComplete` processes and
        // no buffered ticks: the defensive drain inside `handle_resync_complete`
        // installs the bundle and the completion fires in the SAME batch, after
        // the install.
        let mut client = NetworkedClient::new();
        let (src, w) = src_world_with_segments(1);
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());
        client.host.universe_mut().set_current_tick(10);
        client
            .sim_state
            .deferred_world_bundles
            .entry(10)
            .or_default()
            .push((bundle_for(&src, w, 10), empty_spatial(w, 10)));

        let batch = client.process(resync_complete(10, ResyncKind::SubscribeDriven, w));

        assert_eq!(
            segment_count_for_world(&client, w),
            1,
            "the defensive drain installed the bundle in-batch"
        );
        assert!(
            batch
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "the completion fires in the same ReceiveResyncComplete batch"
        );
        assert!(
            client
                .sim_state
                .pending_subscribe_resync_completions
                .is_empty(),
            "no pending completion lingers"
        );
    }

    // ---- 5. Full supersedes a straddling deferred bundle (regression pin) ---

    #[test]
    fn full_resync_supersedes_straddling_deferred_bundle() {
        // Regression pin for the pre-existing straddle hazard: a subscribe-driven
        // bundle deferred at tick T straddles a Full resync completing at the
        // same T. The Full branch's `deferred_world_bundles.clear()` drops the
        // stale bundle so it never installs over the authoritative post-Full
        // state, and no SubscribeDriven completion fires. Bidirectional: with
        // the `.clear()` neutered, the defensive drain installs the stale
        // 2-segment bundle over the 1-segment Full state and this fails.
        let mut client = NetworkedClient::new();
        let w = WorldId(0);
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());

        // Install the authoritative "Full" state: a single segment at the
        // current cursor (0).
        let (src_full, _) = src_world_with_segments(1);
        let _ = apply_world_snapshot_bundle_immediate_inner(
            client.host.universe_mut(),
            &mut client.sim_state,
            &mut client.services,
            &mut client.spatial,
            bundle_for(&src_full, w, 0),
            empty_spatial(w, 0),
        );
        assert_eq!(
            segment_count_for_world(&client, w),
            1,
            "Full state: 1 segment"
        );

        // A prior subscribe-driven resync left a DIFFERENT (2-segment) bundle
        // deferred at tick 10, plus its pending completion.
        let (src_stale, _) = src_world_with_segments(2);
        client
            .sim_state
            .deferred_world_bundles
            .entry(10)
            .or_default()
            .push((bundle_for(&src_stale, w, 10), empty_spatial(w, 10)));
        client
            .sim_state
            .pending_subscribe_resync_completions
            .insert(10);

        // A Full resync completes at the same at_tick (10) — set_current_tick(10)
        // in the Full branch lands the cursor exactly on the stale bundle's key.
        let batch = client.process(resync_complete(10, ResyncKind::Full, w));

        assert_eq!(
            segment_count_for_world(&client, w),
            1,
            "the stale 2-segment bundle did NOT install — Full state preserved"
        );
        assert!(
            !batch
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "no SubscribeDriven completion fires (the pending completion was cleared)"
        );
        assert!(
            batch.iter().any(|o| is_completed(o, 10, ResyncKind::Full)),
            "the Full completion fires"
        );
        assert!(
            client.sim_state.deferred_world_bundles.is_empty(),
            "the straddling deferred bundle map was cleared"
        );
    }

    // ---- 6. SubscribeDriven zero-bundle fallback (positive pin) -------------

    #[test]
    fn subscribe_driven_completion_zero_bundle_fallback() {
        // A subscribe-driven resync whose stream shipped NO world bundle at
        // `at_tick` (nothing deferred, no buffered ticks) has nothing for the
        // deferred-bundle drain to install — so the completion would never
        // fire from a drain. The zero-bundle fallback at the tail of the
        // post-drain phase emits it in the same `ReceiveResyncComplete` batch.
        // Deleting that fallback leaves the completion unfired and fails this
        // test (the liveness arm has no other cover).
        let mut client = NetworkedClient::new();
        let w = WorldId(0);
        client
            .host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());

        let batch = client.process(resync_complete(10, ResyncKind::SubscribeDriven, w));

        assert!(
            batch
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "the zero-bundle fallback emits the completion in the ReceiveResyncComplete batch"
        );
        assert!(
            client
                .sim_state
                .pending_subscribe_resync_completions
                .is_empty(),
            "the fallback consumed the pending completion"
        );
    }

    // ---- 7. Concurrent wrapper: Full emits the completion first -------------

    #[test]
    fn concurrent_full_resync_emits_completion_first() {
        // B1 regression pin: the `ConcurrentNetworkedClient::process`
        // `ReceiveResyncComplete` arm must emit the same
        // `ResyncCompleted { Full }` barrier as the bare path — the whole #239
        // feature was dead on the concurrent wrapper (the old duplicated arm
        // emitted nothing). Fails against that old arm (empty batch).
        let client =
            crate::concurrent::ConcurrentNetworkedClient::from_inner(NetworkedClient::new());

        let outputs = client.process(resync_complete(10, ResyncKind::Full, WorldId(0)));

        assert!(
            outputs
                .first()
                .is_some_and(|o| is_completed(o, 10, ResyncKind::Full)),
            "the first output of the concurrent Full resync is ResyncCompleted {{ Full }}, got {:?}",
            outputs
        );
    }

    // ---- 8. Concurrent wrapper: Full supersedes a straddling bundle --------

    #[test]
    fn concurrent_full_resync_supersedes_straddling_deferred_bundle() {
        // B1 regression pin on the concurrent path: the straddle-divergence fix
        // (`Full` clears `deferred_world_bundles`) must apply on the wrapper
        // too. The old duplicated arm lacked the clear, so the stale bundle
        // installed over post-Full state — this fails against it (stale
        // 2-segment install over the 1-segment Full state, plus a spurious
        // SubscribeDriven completion).
        let mut bare = NetworkedClient::new();
        let w = WorldId(0);
        bare.host
            .universe_mut()
            .ensure_world(w, WorldCoords::default());

        // Install the authoritative "Full" state: a single segment at cursor 0.
        let (src_full, _) = src_world_with_segments(1);
        let _ = apply_world_snapshot_bundle_immediate_inner(
            bare.host.universe_mut(),
            &mut bare.sim_state,
            &mut bare.services,
            &mut bare.spatial,
            bundle_for(&src_full, w, 0),
            empty_spatial(w, 0),
        );

        // A prior subscribe-driven resync left a DIFFERENT (2-segment) bundle
        // deferred at tick 10, plus its pending completion.
        let (src_stale, _) = src_world_with_segments(2);
        bare.sim_state
            .deferred_world_bundles
            .entry(10)
            .or_default()
            .push((bundle_for(&src_stale, w, 10), empty_spatial(w, 10)));
        bare.sim_state
            .pending_subscribe_resync_completions
            .insert(10);

        let client = crate::concurrent::ConcurrentNetworkedClient::from_inner(bare);

        // A Full resync completes at the same at_tick (10) — set_current_tick(10)
        // in the Full branch lands the cursor exactly on the stale bundle's key.
        let batch = client.process(resync_complete(10, ResyncKind::Full, w));

        assert!(
            !batch
                .iter()
                .any(|o| is_completed(o, 10, ResyncKind::SubscribeDriven)),
            "no SubscribeDriven completion fires on the concurrent path (pending cleared)"
        );
        assert!(
            batch.iter().any(|o| is_completed(o, 10, ResyncKind::Full)),
            "the Full completion fires on the concurrent path"
        );

        let mut sim = client.lock_sim();
        let seg_count = sim
            .universe()
            .segment_to_world()
            .iter()
            .filter(|(_, wid)| **wid == w)
            .count();
        assert_eq!(
            seg_count, 1,
            "the stale 2-segment bundle did NOT install on the concurrent path — Full state preserved"
        );
        assert!(
            sim.sim_state_mut().deferred_world_bundles.is_empty(),
            "the straddling deferred bundle map was cleared on the concurrent path"
        );
    }
}

#[cfg(test)]
mod spatial_apply_ack_tests {
    //! The applied-frame drain in `handle_spatial_tick` acks the
    //! originating request by removing its `request_to_handle` forward
    //! mapping. That removal MUST be guarded by handle-match: `request_id`
    //! is client-local and collides across originators, and a server-origin
    //! apply carries the fixed `request_id` 0. Without the guard, a
    //! server-origin (or foreign-client) apply would evict whatever this
    //! client parked at that `request_id` — pinned here for `request_id` 0,
    //! the client's own first allocation.
    use super::*;
    use factory_drone::mutation::AppliedSpatialSegmentMutation;
    use factory_protocol::ScheduledMutationHandle;
    use factory_types::SegmentId;

    fn applied(request_id: u64, handle: ScheduledMutationHandle) -> AppliedSpatialSegmentMutation {
        AppliedSpatialSegmentMutation {
            request_id,
            handle,
            segment_id: SegmentId::new(0, 0),
            operations: vec![],
            operation_failures: vec![],
        }
    }

    fn spatial_with_applies(applies: Vec<AppliedSpatialSegmentMutation>) -> SpatialTick {
        let mut spatial = SpatialTick::new_drone_only(0, DroneSegmentOutputs::default());
        spatial.spatial_segment_mutations_applied = Arc::from(applies);
        spatial
    }

    #[test]
    fn server_origin_apply_does_not_evict_own_request_zero_mapping() {
        let mut client = NetworkedClient::new();
        // `handle_spatial_tick` short-circuits unless Running.
        client.sim_state.state = ClientState::Running;
        let own_handle = ScheduledMutationHandle::new(1, 100);
        client
            .sim_state
            .requests
            .request_to_handle
            .insert(0, own_handle);

        // Server-origin apply: fixed `request_id` 0, a foreign
        // (server-allocated) handle that does NOT match our binding.
        let outputs = client.handle_spatial_tick(spatial_with_applies(vec![applied(
            0,
            ScheduledMutationHandle::new(1, 999),
        )]));

        assert_eq!(
            client.sim_state.requests.request_to_handle.get(&0),
            Some(&own_handle),
            "a server-origin (request_id 0, foreign handle) apply must NOT evict \
             the client's own request-0 mapping"
        );
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::SpatialMutationApplied(_))),
            "the apply is still surfaced to the embedder"
        );
    }

    #[test]
    fn own_handle_apply_still_evicts() {
        // Non-vacuous companion: when the applied handle MATCHES our
        // binding (our own request), the drain still evicts — the guard is
        // handle-match, not a blanket skip of the removal.
        let mut client = NetworkedClient::new();
        client.sim_state.state = ClientState::Running;
        let own_handle = ScheduledMutationHandle::new(1, 100);
        client
            .sim_state
            .requests
            .request_to_handle
            .insert(0, own_handle);

        let _ = client.handle_spatial_tick(spatial_with_applies(vec![applied(0, own_handle)]));

        assert!(
            !client.sim_state.requests.request_to_handle.contains_key(&0),
            "an apply whose handle matches our binding evicts the mapping"
        );
    }
}
