//! Synchronous state machine for factory client simulation.
//!
//! This crate provides `ClientSubsystem`, a pure synchronous API for running
//! factory client simulation. It is transport-agnostic - networking is handled
//! by the embedding application.
//!
//! # Two Modes of Operation
//!
//! ## Networked Mode
//!
//! For multiplayer games connected to a server:
//!
//! ```ignore
//! let mut client = ClientSubsystem::new();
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
//! let world = client.sole_world().unwrap();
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
//!     // Render with interpolation
//!     let render = RenderTick::new(client.current_tick(), frame_fraction);
//!     if let Some(cache) = client.belt_cache_mut(segment_id) {
//!         // ... render belts
//!     }
//! }
//! ```
//!
//! # Render Caches
//!
//! For rendering, use the cache-based observation APIs with sub-tick interpolation:
//!
//! - **Factories**: `set_observed_factories()` + sync-on-execute + `factory_cache().get(id).progress(render)`
//! - **Belts**: `belt_cache_mut().get_mut(belt_id).distances(render)`
//!
//! Use [`RenderTick`] for sub-tick interpolation (combines integer tick + fractional component).
//! Caches use lazy computation - values are synced on wake events and interpolated on query.

mod active_power_buffer_cache;
mod belt_cache;
mod buffer_cache;
mod entity_cache;
mod factory_cache;
mod fluid_buffer_cache;
mod fluid_network_cache;
mod render_tick;
mod services;
pub mod world;

pub use active_power_buffer_cache::ActivePowerBufferCacheEntry;
pub use belt_cache::{BeltCacheEntry, LocalBeltCache};
pub use entity_cache::EntityCache;
pub use factory_cache::FactoryCacheEntry;
pub use fluid_buffer_cache::FluidBufferCacheEntry;
pub use fluid_network_cache::{FluidNetworkPoolCache, FluidNetworkPoolCacheEntry};
pub use render_tick::RenderTick;
pub use services::ClientServices;
pub use world::{ClientWorldMut, ClientWorldRef, ObservationMut, ObservationRef, ObservationSet};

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
    CommitResult, MutationError, RecipeChangeInfo, SegmentMutation,
};
pub use factory_core::world::{AddSegmentError, InsertError, SegmentEntityError, WorldCountError};
pub use factory_types::{ResearchContribution, ResearchTypeId};

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use factory_core::world::segment::Segment;
use factory_core::world::{Universe, UniverseSnapshot};
use factory_protocol::DroneFlightSchedule;
use factory_protocol::mutation::{
    AppliedMutation, CommitMode, MutationErrorKind, MutationOp, MutationRejected, MutationRequest,
    MutationScheduled,
};
use factory_types::{
    DroneNetworkId, FactoryId, SegmentId, SlotLimitConfigId, Ticks, TransportCostConfigId, WorldId,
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
        incoming_flights: Vec<DroneFlightSchedule>,
        /// Mutations that were applied at this tick (from `ServerTick::mutations_applied`).
        /// Client uses these for ID mapping confirmations.
        mutations_applied: Vec<AppliedMutation>,
        /// Authoritative checksums for this tick if the server emitted any
        /// (non-empty only on `CHECKSUM_INTERVAL_TICKS` cadence ticks).
        /// Client compares against its own post-tick `state_hash` and emits
        /// `ClientOutput::RequestResync` on mismatch. `Arc<[_]>` so the
        /// server can fan the same allocation out to all clients.
        world_checksums: Arc<[(WorldId, u64)]>,
    },
    /// Received a mutation scheduled broadcast from server.
    ReceiveMutationScheduled(MutationScheduled),
    /// Received a mutation rejection from server (for our request).
    ReceiveMutationRejected(MutationRejected),
    /// Received a full universe snapshot from server (initial sync or resync).
    ReceiveUniverseSnapshot {
        snapshot: Box<UniverseSnapshot>,
        /// Mutations scheduled but not yet applied. Client queues these
        /// for future application at their `apply_at_tick`.
        pending_mutations: Vec<MutationScheduled>,
    },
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
    SendMutationRequest(MutationRequest),
    /// A mutation we requested was accepted and scheduled by the server.
    MutationAccepted {
        request_id: u64,
        apply_at_tick: Ticks,
    },
    /// A mutation we requested was rejected by the server.
    MutationRejected {
        request_id: u64,
        error: MutationErrorKind,
    },
    /// A mutation was applied at this tick (includes ID mappings).
    MutationApplied(Box<AppliedMutation>),
    /// Tick completed locally.
    TickCompleted { tick: Ticks },
    /// Local `Universe::state_hash` diverged from the authoritative checksum
    /// broadcast in `ServerTick::world_checksums`. Game layer should forward
    /// this to the server as `ServerInput::ClientRequestResync { at_tick,
    /// local_checksum }` so the server ships a fresh `UniverseSnapshot`.
    /// The client auto-rate-limits: no further `RequestResync` outputs
    /// fire until the snapshot arrives and clears the in-flight flag.
    RequestResync { at_tick: Ticks, local_checksum: u64 },
}

/// Synchronous client simulation state machine.
///
/// This runs local simulation of assigned segments and syncs with the server
/// using lockstep tick synchronization. It is transport-agnostic.
pub struct ClientSubsystem {
    /// Rendering and observation services.
    services: ClientServices,
    /// Current state.
    state: ClientState,
    /// Segments pending load (networked mode only).
    pending_segments: Vec<SegmentId>,
    /// Mutation requests awaiting server acknowledgement (request_id → sent_at_tick).
    pending_requests: HashMap<u64, Ticks>,
    /// Mutations scheduled for future application, keyed by apply_at_tick.
    scheduled_mutations: BTreeMap<Ticks, Vec<MutationScheduled>>,
    /// Next request ID to assign (monotonically increasing).
    next_request_id: u64,
    /// Set when `handle_tick` detected a checksum mismatch and emitted a
    /// `RequestResync` output. Suppresses further resync requests until a
    /// `UniverseSnapshot` arrives (which clears the flag in
    /// `handle_world_snapshot`). Rate-limit fallback so a persistent
    /// desync can't spam the server.
    awaiting_resync: bool,
    /// Scratch buffer reused by [`ClientView::post_tick_sync_impl`] to
    /// iterate worlds for APB sync without allocating a fresh `Vec` each
    /// tick. Lives here (not on `ClientView`) because `ClientView` is a
    /// per-call transient bundle.
    world_sync_scratch: Vec<WorldId>,
}

/// Owns a `SimHost` plus a `ClientSubsystem` sidecar. Top-level container
/// for networked and offline client deployments; sole owner of `Universe` on
/// the client side.
pub struct NetworkedClient {
    host: factory_core::SimHost,
    client: ClientSubsystem,
}

/// Transient bundle of disjoint `&mut` borrows into a `ClientSubsystem` plus a
/// `Universe` borrowed from an external `SimHost`. Methods that need to mutate
/// `Universe` and `ClientSubsystem` fields (caches, scheduled mutations, etc.) at
/// the same time live here instead of on `ClientSubsystem`, so the borrow
/// checker can see the two borrows as disjoint fields of the view.
///
/// Constructed by `NetworkedClient::view_mut` (and in the future by
/// `ListenHost`), which owns the `SimHost` and hands out the `&mut Universe`.
/// Internal helpers called from multiple `ClientView` methods take disjoint
/// field parameters directly (`&mut Universe`, `&mut ClientServices`, …) as
/// free functions to avoid coarse `&mut self` reborrows.
pub struct ClientView<'a> {
    universe: &'a mut Universe,
    client: &'a mut ClientSubsystem,
}

impl NetworkedClient {
    /// Creates a new networked client (starts in `AwaitingWelcome` state).
    pub fn new() -> Self {
        Self {
            host: factory_core::SimHost::new(Universe::new()),
            client: ClientSubsystem {
                services: ClientServices::new(),
                state: ClientState::AwaitingWelcome,
                pending_segments: Vec::new(),
                pending_requests: HashMap::new(),
                scheduled_mutations: BTreeMap::new(),
                next_request_id: 0,
                awaiting_resync: false,
                world_sync_scratch: Vec::new(),
            },
        }
    }

    /// Constructs a standalone `NetworkedClient` in `Running` state without
    /// going through the networked welcome handshake.
    ///
    /// This is a test-only shim for exercising client-sidecar behavior
    /// without a server. It does NOT route mutations through the
    /// server tick path, so it is NOT appropriate for gameplay. Use
    /// [`factory_host::ListenHost`] for single-player, which wraps a
    /// standalone client plus an authoritative `ServerSubsystem` against
    /// one shared `Universe`.
    pub fn new_standalone() -> Self {
        Self {
            host: factory_core::SimHost::new(Universe::new()),
            client: ClientSubsystem {
                services: ClientServices::new(),
                state: ClientState::Running,
                pending_segments: Vec::new(),
                pending_requests: HashMap::new(),
                scheduled_mutations: BTreeMap::new(),
                next_request_id: 0,
                awaiting_resync: false,
                world_sync_scratch: Vec::new(),
            },
        }
    }

    /// Returns a transient `ClientView` bundling `&mut Universe` with the sidecar.
    pub fn view_mut(&mut self) -> ClientView<'_> {
        ClientView {
            universe: self.host.universe_mut(),
            client: &mut self.client,
        }
    }

    /// Returns a world-scoped read facade (core reads + cache reads). Returns
    /// `None` if `id` is unknown.
    pub fn world(&self, id: WorldId) -> Option<ClientWorldRef<'_>> {
        let core = self.host.universe().world(id)?;
        Some(ClientWorldRef::new(core, &self.client.services))
    }

    /// Returns a world-scoped mutation facade. Returns `None` if `id` is
    /// unknown.
    pub fn world_mut(&mut self, id: WorldId) -> Option<ClientWorldMut<'_>> {
        let core = self.host.universe_mut().world_mut(id)?;
        Some(ClientWorldMut::new(core, &mut self.client.services))
    }

    /// Returns a world-scoped observation read facade. Returns `None` if `id`
    /// is unknown.
    pub fn observation(&self, id: WorldId) -> Option<ObservationRef<'_>> {
        let universe = self.host.universe();
        universe.world(id)?;
        Some(ObservationRef::new(&self.client.services, universe, id))
    }

    /// Returns a world-scoped observation mutation facade. Returns `None` if
    /// `id` is unknown.
    pub fn observation_mut(&mut self, id: WorldId) -> Option<ObservationMut<'_>> {
        self.host.universe().world(id)?;
        Some(ObservationMut::new(
            &mut self.client.services,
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

    /// Returns a reference to the underlying `ClientSubsystem` sidecar.
    pub fn sidecar(&self) -> &ClientSubsystem {
        &self.client
    }

    /// Returns a mutable reference to the underlying `ClientSubsystem` sidecar.
    pub fn sidecar_mut(&mut self) -> &mut ClientSubsystem {
        &mut self.client
    }

    /// Returns the current state.
    pub fn state(&self) -> ClientState {
        self.client.state.clone()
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

    /// Returns the single world ID when exactly one world exists.
    ///
    /// Use in single-world client code; errors loudly the moment a second
    /// world is added, forcing callers to handle multi-world explicitly.
    pub fn sole_world(&self) -> Result<WorldId, WorldCountError> {
        self.host.universe().sole_world()
    }

    /// Iterates all world IDs in insertion order.
    pub fn worlds(&self) -> impl Iterator<Item = WorldId> + '_ {
        self.host.universe().worlds()
    }

    /// Returns a copy of the stack size configuration.
    pub fn stack_size_config(&self) -> StackSizeConfig {
        self.host.universe().stack_size_config().clone()
    }

    /// Replaces the stack size configuration.
    ///
    /// Avoids handing out `&mut StackSizeConfig` which would hold a
    /// `&mut ClientSubsystem` borrow and block `tick()` for the reference's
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
        &self.client.services
    }

    /// Returns a mutable reference to the client services.
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.client.services
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ClientInput) -> Vec<ClientOutput> {
        match input {
            ClientInput::ReceiveWelcome {
                assigned_segments,
                initial_tick: _, // TODO(netcode): Use initial_tick to sync universe tick counter on mid-session join
            } => self.handle_welcome(assigned_segments),
            ClientInput::LoadSegment {
                segment_id,
                segment,
            } => self.handle_load_segment(segment_id, *segment),
            ClientInput::ReceiveTick {
                tick,
                incoming_flights,
                mutations_applied,
                world_checksums,
            } => self.handle_tick(tick, incoming_flights, mutations_applied, world_checksums),
            ClientInput::ReceiveMutationScheduled(scheduled) => {
                self.handle_mutation_scheduled(scheduled)
            }
            ClientInput::ReceiveMutationRejected(rejected) => {
                self.handle_mutation_rejected(rejected)
            }
            ClientInput::ReceiveUniverseSnapshot {
                snapshot,
                pending_mutations,
            } => self.handle_world_snapshot(*snapshot, pending_mutations),
            ClientInput::Disconnected => {
                self.client.state = ClientState::Disconnected;
                // Clear the in-flight resync flag so that a reconnected
                // client doesn't stay stuck in "awaiting resync" from a
                // previous session.
                self.client.awaiting_resync = false;
                vec![]
            }
        }
    }

    /// Runs a tick locally without server input (offline/self-hosted mode).
    ///
    /// Only works when state is `Running`. Returns `TickCompleted` output.
    /// Does not produce `SendTickAck` since there is no server.
    pub fn tick(&mut self) -> Vec<ClientOutput> {
        if !matches!(self.client.state, ClientState::Running) {
            return vec![];
        }

        self.view_mut().tick_local(&[])
    }

    // -------------------------------------------------------------------------
    // Mutation Requests (Networked Mode)
    // -------------------------------------------------------------------------

    /// Requests a mutation on a segment via the server.
    ///
    /// Returns the `request_id` assigned to this request. The request is NOT
    /// applied locally — the client waits for `ReceiveMutationScheduled` from
    /// the server. Emits `SendMutationRequest` output for the transport layer.
    ///
    /// The game frontend MAY show a ghost/placeholder visual, but that is
    /// purely cosmetic and not managed by factory-lib.
    pub fn request_mutation(
        &mut self,
        segment_id: SegmentId,
        operations: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
    ) -> (u64, Vec<ClientOutput>) {
        let request_id = self.client.next_request_id;
        self.client.next_request_id += 1;

        self.client
            .pending_requests
            .insert(request_id, self.current_tick());

        let request = MutationRequest {
            request_id,
            segment_id,
            operations,
            operation_metadata: metadata,
            commit_mode: CommitMode::Atomic,
        };

        (request_id, vec![ClientOutput::SendMutationRequest(request)])
    }

    /// Returns the number of pending mutation requests awaiting server response.
    pub fn pending_mutation_count(&self) -> usize {
        self.client.pending_requests.len()
    }

    /// Returns the number of mutations scheduled for future ticks.
    pub fn scheduled_mutation_count(&self) -> usize {
        self.client
            .scheduled_mutations
            .values()
            .map(|v| v.len())
            .sum()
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

    fn handle_mutation_scheduled(&mut self, scheduled: MutationScheduled) -> Vec<ClientOutput> {
        let request_id = scheduled.request_id;
        let apply_at_tick = scheduled.apply_at_tick;

        // Check if this is a response to one of our pending requests
        let is_ours = self.client.pending_requests.remove(&request_id).is_some();

        // Deduplicate: if already queued (e.g. transport retransmission), skip enqueueing.
        let already_queued = self
            .client
            .scheduled_mutations
            .values()
            .any(|v| v.iter().any(|m| m.request_id == request_id));
        if !already_queued {
            // Queue for application at the scheduled tick
            self.client
                .scheduled_mutations
                .entry(apply_at_tick)
                .or_default()
                .push(scheduled);
        }

        if is_ours {
            vec![ClientOutput::MutationAccepted {
                request_id,
                apply_at_tick,
            }]
        } else {
            vec![]
        }
    }

    fn handle_mutation_rejected(&mut self, rejected: MutationRejected) -> Vec<ClientOutput> {
        let request_id = rejected.request_id;

        // Remove from pending if it was ours
        if self.client.pending_requests.remove(&request_id).is_some() {
            vec![ClientOutput::MutationRejected {
                request_id,
                error: rejected.error,
            }]
        } else {
            // Rejection for unknown request — ignore
            vec![]
        }
    }

    fn handle_world_snapshot(
        &mut self,
        snapshot: UniverseSnapshot,
        pending_mutations: Vec<MutationScheduled>,
    ) -> Vec<ClientOutput> {
        info!(
            "Received universe snapshot at tick {} with {} segments",
            snapshot.current_tick,
            snapshot.segments.len()
        );

        // Replace local universe with the snapshot state
        *self.host.universe_mut() = Universe::from_snapshot(snapshot);

        // Queue pending mutations for future application
        self.client.scheduled_mutations.clear();
        for mutation in pending_mutations {
            self.client
                .scheduled_mutations
                .entry(mutation.apply_at_tick)
                .or_default()
                .push(mutation);
        }

        // Clear in-flight requests (stale after snapshot)
        self.client.pending_requests.clear();

        // Snapshot delivery clears any in-flight resync request: the local
        // universe is now authoritative and the next checksum comparison
        // starts from a clean slate.
        self.client.awaiting_resync = false;

        // Clear and rebuild render caches for the new universe state
        self.client.services = ClientServices::new();

        // Clear pending segment loads (snapshot replaces the LoadSegment flow)
        self.client.pending_segments.clear();

        self.client.state = ClientState::Running;
        vec![ClientOutput::Ready]
    }

    fn handle_welcome(&mut self, assigned_segments: Vec<SegmentId>) -> Vec<ClientOutput> {
        self.client.pending_segments = assigned_segments;
        self.client.state = ClientState::LoadingSegments {
            loaded: 0,
            total: self.client.pending_segments.len(),
        };

        info!(
            "Received welcome with {} segments",
            self.client.pending_segments.len()
        );

        // Request first segment (or go directly to Ready if none)
        if let Some(&segment_id) = self.client.pending_segments.first() {
            vec![ClientOutput::NeedSegment { segment_id }]
        } else {
            self.client.state = ClientState::Running;
            vec![ClientOutput::Ready]
        }
    }

    fn handle_load_segment(
        &mut self,
        segment_id: SegmentId,
        segment: Segment,
    ) -> Vec<ClientOutput> {
        // Add segment to universe
        let world_id = self.host.universe().sole_world().unwrap();
        if let Err(e) = self
            .host
            .universe_mut()
            .insert_segment(world_id, segment_id, segment)
        {
            tracing::error!("Failed to load segment {:?}: {:?}", segment_id, e);
            return vec![];
        }

        // Remove from pending
        self.client.pending_segments.retain(|&id| id != segment_id);

        // Update state
        if let ClientState::LoadingSegments { loaded, total } = &mut self.client.state {
            *loaded += 1;
            info!("Loaded segment {:?} ({}/{})", segment_id, *loaded, *total);
        }

        // Request next or transition to Running
        if let Some(&next_segment) = self.client.pending_segments.first() {
            vec![ClientOutput::NeedSegment {
                segment_id: next_segment,
            }]
        } else {
            self.client.state = ClientState::Running;
            vec![ClientOutput::Ready]
        }
    }

    fn handle_tick(
        &mut self,
        _tick: Ticks, // TODO(netcode): Validate server tick matches expected next tick
        incoming_flights: Vec<DroneFlightSchedule>,
        mutations_applied: Vec<AppliedMutation>,
        world_checksums: Arc<[(WorldId, u64)]>,
    ) -> Vec<ClientOutput> {
        if !matches!(self.client.state, ClientState::Running) {
            return vec![];
        }

        let mut outputs = self.view_mut().tick_local(&incoming_flights);

        // Emit MutationApplied outputs for each applied mutation (ID mapping confirmation)
        for applied in mutations_applied {
            outputs.push(ClientOutput::MutationApplied(Box::new(applied)));
        }

        // Desync detection: if the server broadcast an authoritative checksum
        // for this tick, hash the local universe and compare. Mismatch emits a
        // single `RequestResync` output; the client then suppresses further
        // resync requests (via `awaiting_resync`) until a `UniverseSnapshot`
        // arrives and clears the flag, so a persistent mismatch can't spam
        // the server.
        if !world_checksums.is_empty() && !self.client.awaiting_resync {
            // For now, single default world — compare the first checksum
            let local_hash = self.host.universe().state_hash();
            for &(world_id, server_hash) in world_checksums.iter() {
                if local_hash != server_hash {
                    let at_tick = self.host.universe().current_tick();
                    warn!(
                        "Client-side desync detected at tick {} (world {:?}): \
                         local={:016x}, server={:016x}; requesting resync",
                        at_tick, world_id, local_hash, server_hash
                    );
                    self.client.awaiting_resync = true;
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
        // transit). Suppressing acks lets the server's RESYNC_TIMEOUT fire
        // cleanly when the snapshot is lost, and the first post-snapshot
        // ack (after handle_world_snapshot clears the flag) is the genuine
        // signal that the client is back in sync.
        if !self.client.awaiting_resync {
            outputs.push(ClientOutput::SendTickAck {
                tick: self.current_tick(),
            });
        }

        outputs
    }
}

impl Default for NetworkedClient {
    fn default() -> Self {
        Self::new()
    }
}

/// Apply a list of `MutationOp`s to a `SegmentMutation`.
///
/// Delegates to the shared [`factory_protocol::mutation::apply_ops_to_mutation`]
/// executor so client and server replay wire ops through a single source of
/// truth — the function lives in factory-protocol because that crate owns the
/// `MutationOp` wire definition.
use factory_protocol::mutation::apply_ops_to_mutation;

/// Prune render caches in response to a `CommitResult`: removes cache entries
/// for removed belts/factories and invalidates buffer caches for resized factories.
///
/// Free function so it can be called from `ClientView` methods that hold disjoint
/// field borrows, without needing `&mut ClientSubsystem`.
fn prune_commit_caches(
    universe: &Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    // Belts: route through `unobserve_belt` so `belt_observations` is cleaned
    // alongside `belt_caches`. `BeltId` slots are reused by tombstoned SoA
    // arrays; if a removed belt's id stays in the observation set, a reused
    // slot's new belt would be silently observed.
    for &belt_id in &commit.removed_belts {
        services.unobserve_belt(segment_id, belt_id);
    }
    if !commit.removed_factories.is_empty() {
        if let Some(cache) = services.factory_cache_mut(segment_id) {
            for &factory_id in &commit.removed_factories {
                cache.unobserve(factory_id);
            }
            cache.cleanup_stale();
        }
        if let Some(cache) = services.fluid_buffer_cache_mut(segment_id) {
            for &factory_id in &commit.removed_factories {
                cache.unobserve(factory_id);
            }
            cache.cleanup_stale();
        }
    }
    for &factory_id in &commit.removed_factories {
        services.invalidate_factory_buffer_cache(segment_id, factory_id);
    }
    // Fluid tanks: same slot-reuse concern as belts. `FluidTankId` is a
    // tombstoned narrow index; a stale `FluidTankRef` in the per-world
    // observed-tanks Vec would silently observe the next tank allocated in
    // the freed slot. Route through `unobserve_fluid_tank` for the tank's
    // owning world.
    if !commit.removed_tanks.is_empty()
        && let Some(world_id) = universe.world_for_segment(segment_id)
    {
        for &(tank_id, _) in &commit.removed_tanks {
            let tank_ref = factory_types::FluidTankRef::new(segment_id, tank_id);
            services.unobserve_fluid_tank(world_id, tank_ref);
        }
    }
    for change in &commit.recipe_changes {
        match change {
            RecipeChangeInfo::BufferResize { factory, .. } => {
                services.invalidate_factory_buffer_cache(segment_id, *factory);
            }
            RecipeChangeInfo::FluidBufferResize { factory, .. } => {
                services.invalidate_factory_buffer_cache(segment_id, *factory);
            }
            _ => {}
        }
    }
}

impl<'a> ClientView<'a> {
    /// Constructs a `ClientView` from disjoint borrows. Used by
    /// `NetworkedClient::view_mut` and by `factory-host::ListenHost` to run
    /// client-side cache sync against a universe borrowed from an external
    /// `SimHost`.
    pub fn new(universe: &'a mut Universe, client: &'a mut ClientSubsystem) -> Self {
        Self { universe, client }
    }

    /// Mutates a segment and synchronizes render caches in a single step.
    pub fn mutate_segment<F>(
        &mut self,
        segment_id: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        let result = self.universe.mutate_segment(segment_id, f);

        if let Some(Ok(ref commit)) = result {
            apply_commit_cache_effects_impl(
                self.universe,
                &mut self.client.services,
                segment_id,
                commit,
            );
        }

        result
    }

    /// Apply cache-effect consequences of a `CommitResult`. Public so the
    /// listen-host path can route server-originated commits back into the
    /// client cache without duplicating the logic here.
    pub fn apply_commit_cache_effects(&mut self, segment_id: SegmentId, commit: &CommitResult) {
        apply_commit_cache_effects_impl(
            self.universe,
            &mut self.client.services,
            segment_id,
            commit,
        );
    }

    /// Runs one local simulation tick and syncs render caches.
    ///
    /// Used by `NetworkedClient::tick` / `process(ReceiveTick)`. Listen-host
    /// mode uses `post_tick_sync` instead (no local universe run).
    pub fn tick_local(
        &mut self,
        // TODO(netcode): apply incoming drone flights to the local universe
        // before running the tick. Intentionally unused today — the
        // networked handle_tick path already carries these but the apply
        // logic is not wired up yet. Not a Phase 2 regression.
        _incoming_flights: &[DroneFlightSchedule],
    ) -> Vec<ClientOutput> {
        apply_scheduled_mutations_impl(
            self.universe,
            &mut self.client.services,
            &mut self.client.scheduled_mutations,
        );

        let world_run_span =
            tracing::info_span!("world_run", tick = self.universe.current_tick()).entered();
        self.universe.run();
        world_run_span.exit();

        self.post_tick_sync_impl();

        let tick = self.universe.current_tick();
        vec![ClientOutput::TickCompleted { tick }]
    }

    /// Sync render caches against current universe state without advancing the
    /// universe. For listen-host mode where the server already ticked the universe.
    pub fn post_tick_sync(&mut self) -> Vec<ClientOutput> {
        self.post_tick_sync_impl();
        let tick = self.universe.current_tick();
        vec![ClientOutput::TickCompleted { tick }]
    }

    fn post_tick_sync_impl(&mut self) {
        let sync_span = tracing::info_span!("sync_entities").entered();
        for segment_id in self.universe.segment_ids() {
            if let Some(segment_arc) = self.universe.segment(segment_id) {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                self.client
                    .services
                    .sync_entities(&segment, segment.current_tick());
            }
        }
        let tick = self.universe.current_tick();
        // Reuse the scratch buffer so this hot path allocates zero per tick.
        // `world_sync_scratch` is a disjoint field from `services`; the
        // borrow checker sees them as independent mut borrows.
        self.client.world_sync_scratch.clear();
        self.client
            .world_sync_scratch
            .extend(self.universe.worlds_iter().map(|(id, _)| id));
        for &world_id in &self.client.world_sync_scratch {
            self.client
                .services
                .sync_active_power_buffers(self.universe, world_id, tick);
            self.client
                .services
                .sync_fluid_network_pools(self.universe, world_id, tick);
        }
        sync_span.exit();
    }
}

/// Disjoint-field helper so callers inside `ClientView` methods can invoke
/// it without a coarse `&mut self` borrow.
pub(crate) fn apply_commit_cache_effects_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    prune_commit_caches(universe, services, segment_id, commit);

    let fluid_resized: Vec<FactoryId> = commit
        .recipe_changes
        .iter()
        .filter_map(|change| match change {
            RecipeChangeInfo::FluidBufferResize { factory, .. } => Some(*factory),
            _ => None,
        })
        .collect();
    if !fluid_resized.is_empty()
        && let Some(segment_arc) = universe.segment(segment_id)
    {
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        if let Some(cache) = services.fluid_buffer_cache_mut(segment_id) {
            for &factory_id in &fluid_resized {
                if cache.is_observed(factory_id) {
                    let entry = cache.get_or_create(factory_id);
                    entry.sync(factory_id, &segment, tick);
                }
            }
        }
    }
}

/// Disjoint-field helper for applying scheduled mutations.
fn apply_scheduled_mutations_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    scheduled: &mut BTreeMap<Ticks, Vec<MutationScheduled>>,
) {
    let apply_tick = universe.current_tick() + 1;
    let mutations = match scheduled.remove(&apply_tick) {
        Some(m) => m,
        None => return,
    };

    for mutation in &mutations {
        let segment_id = mutation.segment_id;
        let result = universe.mutate_segment(segment_id, |m| {
            apply_ops_to_mutation(m, &mutation.operations);
        });

        match result {
            Some(Ok(commit)) => {
                tracing::debug!(
                    "Client applied mutation request_id={} on segment {:?} at tick {}",
                    mutation.request_id,
                    segment_id,
                    apply_tick,
                );
                apply_commit_cache_effects_impl(universe, services, segment_id, &commit);
            }
            Some(Err(e)) => {
                tracing::warn!(
                    "Client failed to apply mutation request_id={}: {:?}",
                    mutation.request_id,
                    e,
                );
            }
            None => {
                tracing::warn!(
                    "Client mutation request_id={}: segment {:?} not found",
                    mutation.request_id,
                    segment_id,
                );
            }
        }
    }
}
