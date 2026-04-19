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
mod render_tick;
mod services;

pub use active_power_buffer_cache::ActivePowerBufferCacheEntry;
pub use belt_cache::{BeltCacheEntry, LocalBeltCache};
pub use entity_cache::EntityCache;
pub use factory_cache::FactoryCacheEntry;
pub use fluid_buffer_cache::FluidBufferCacheEntry;
pub use render_tick::RenderTick;
pub use services::ClientServices;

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
use std::sync::{Arc, Mutex};

use factory_core::logistics::StorageMode;
use factory_core::power::PowerNetwork;
use factory_core::world::segment::Segment;
use factory_core::world::{Universe, UniverseSnapshot};
use factory_protocol::DroneFlightSchedule;
use factory_protocol::mutation::{
    AppliedMutation, CommitMode, MutationErrorKind, MutationOp, MutationRejected, MutationRequest,
    MutationScheduled,
};
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, DroneNetworkId, EnergyBufferId,
    FactoryFluidPort, FactoryId, FactoryRef, FluidEntityId, FluidNetworkRef, FluidNodeId,
    FluidNodeRef, FluidRate, FluidTankId, FluidVolume, GlobalPosition, ItemType, PassiveConsumerId,
    PassiveFluidSourceId, PassiveGeneratorId, PowerNetworkId, PowerNetworkRef, PowerNodeRef,
    PoweredEntityId, RouterRef, SegmentId, SlotLimitConfigId, StationRef, StationSlotId,
    StorageRef, Ticks, TransportCostConfigId, TransportMode, WorldId,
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

    /// Adds a segment to the specified world with an auto-generated ID.
    ///
    /// Use this in offline mode for setup. In networked mode, use the
    /// `ReceiveWelcome` + `LoadSegment` protocol instead.
    pub fn add_segment(
        &mut self,
        world_id: WorldId,
        segment: Segment,
    ) -> Result<SegmentId, AddSegmentError> {
        self.host.universe_mut().add_segment(world_id, segment)
    }

    /// Inserts a segment with a specific ID into the specified world (for
    /// client sync with server-assigned IDs).
    ///
    /// Prefer [`add_segment()`](Self::add_segment) for offline/single-player mode.
    pub fn insert_segment(
        &mut self,
        world_id: WorldId,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.host
            .universe_mut()
            .insert_segment(world_id, id, segment)
    }

    /// Directly adds a power network to the client's universe.
    ///
    /// Use this in offline mode for setup.
    pub fn add_power_network(
        &mut self,
        world: WorldId,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_power_network(id, network)
    }

    /// Mutates a segment and automatically prunes caches for removed entities.
    ///
    /// This is the preferred way to mutate segments from game code. It wraps
    /// [`Universe::mutate_segment()`] and handles:
    /// - Removing belt cache entries for removed belts (including cascade)
    /// - Unobserving removed factories from factory and fluid buffer caches
    /// - Selectively invalidating buffer ID caches for removed or resized factories
    /// - Re-syncing fluid buffer cache entries on fluid buffer resize
    ///
    /// Returns `None` if the segment doesn't exist.
    pub fn mutate_segment<F>(
        &mut self,
        segment_id: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        self.view_mut().mutate_segment(segment_id, f)
    }

    /// Returns an Arc to a local segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.host.universe().segment(id)
    }

    // === Entity Query Methods ===

    /// Returns connection topology info for a router.
    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        self.host.universe().router_info(router)
    }

    /// Returns the current status of a factory (producing, stalled, idle, etc.).
    pub fn factory_status(&self, factory: FactoryRef) -> Option<FactoryStatus> {
        self.host.universe().factory_status(factory)
    }

    /// Returns the power satisfaction ratio for a factory (0-1024, where 1024 = 100%).
    pub fn factory_satisfaction(&self, factory: FactoryRef) -> Option<u64> {
        self.host.universe().factory_satisfaction(factory)
    }

    /// Returns which power network a factory is connected to.
    pub fn factory_power_network(&self, factory: FactoryRef) -> Option<PowerNetworkRef> {
        self.host.universe().factory_power_network(factory)
    }

    /// Returns full network stats for a factory's power network.
    pub fn factory_network_stats(&self, factory: FactoryRef) -> Option<NetworkStats> {
        self.host.universe().factory_network_stats(factory)
    }

    /// Returns the actual joules delivered per tick to a factory.
    ///
    /// This is the absolute energy amount, unlike satisfaction which is a ratio.
    pub fn factory_power_delivered(&self, factory: FactoryRef) -> Option<u64> {
        self.host.universe().factory_power_delivered(factory)
    }

    // === Segment Queries ===

    /// Returns the number of factories in a segment.
    pub fn factory_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.universe().factory_count(segment)
    }

    /// Returns the number of alive belts in a segment.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.universe().belt_count(segment)
    }

    /// Returns the number of storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.universe().storage_count(segment)
    }

    /// Returns the number of alive routers in a segment.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.universe().router_count(segment)
    }

    // === Power Network Queries ===

    /// Returns the power satisfaction ratio for a network (0-1024, where 1024 = 100%).
    pub fn power_satisfaction(&self, network: PowerNetworkRef) -> u64 {
        self.host
            .universe()
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0)
    }

    /// Returns full stats for a power network (production, consumption, satisfaction, capacity).
    pub fn network_stats(&self, network: PowerNetworkRef) -> Option<NetworkStats> {
        self.host.universe().network_stats(network)
    }

    /// Returns network stats for the network containing a specific power node.
    pub fn power_node_stats(&self, node: PowerNodeRef) -> Option<NetworkStats> {
        self.host
            .universe()
            .world(node.world)?
            .power_node_stats(node)
    }

    /// Returns the network ref that contains a specific power node.
    pub fn network_for_node(&self, node: PowerNodeRef) -> Option<PowerNetworkRef> {
        self.host.universe().network_for_node(node)
    }

    /// Returns the network ref that a powered entity in a specific world is attached to.
    pub fn network_for_entity(
        &self,
        world: WorldId,
        entity: PoweredEntityId,
    ) -> Option<PowerNetworkRef> {
        self.host
            .universe()
            .world(world)?
            .network_for_entity(entity)
    }

    /// Returns all power nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkRef) -> Vec<PowerNodeRef> {
        self.host
            .universe()
            .world(network.world)
            .map(|w| w.nodes_in_network(network))
            .unwrap_or_default()
    }

    /// Returns all powered entities attached to a specific power node.
    pub fn entities_on_node(&self, node: PowerNodeRef) -> Vec<PoweredEntityId> {
        self.host
            .universe()
            .world(node.world)
            .map(|w| w.entities_on_node(node))
            .unwrap_or_default()
    }

    /// Returns the number of power networks.
    pub fn power_network_count(&self) -> usize {
        self.host
            .universe()
            .worlds_iter()
            .map(|(_, w)| w.power_network_count())
            .sum()
    }

    // === Fluid Network Management ===

    /// Flushes a fluid network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// Returns an error if the network has online production or consumption.
    pub fn flush_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        self.host.universe_mut().flush_fluid_network(network)
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.host.universe().fluid_network_count()
    }

    /// Returns the fluid satisfaction ratio for a network (0-1024, where 1024 = 100%).
    pub fn fluid_satisfaction(&self, network: FluidNetworkRef) -> u64 {
        self.host.universe().fluid_satisfaction(network)
    }

    /// Returns the pool level and capacity for a fluid network.
    pub fn fluid_pool_level(&self, network: FluidNetworkRef) -> Option<(FluidVolume, FluidVolume)> {
        self.host.universe().fluid_pool_level(network)
    }

    /// Returns full stats for a fluid network.
    pub fn fluid_network_stats(&self, network: FluidNetworkRef) -> Option<FluidNetworkStats> {
        self.host.universe().fluid_network_stats(network)
    }

    // === Fluid Node Management ===

    /// Adds a fluid node with an auto-generated ID.
    ///
    /// The node is created in its own singleton network.
    /// Returns both the node ID and the network ID.
    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        self.host.universe_mut().add_fluid_node(segment_id)
    }

    /// Removes a fluid node and all its connections.
    ///
    /// Requires all entities to be detached first (returns error otherwise).
    /// Syncs caches for factories affected by any resulting network splits.
    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let result = self.host.universe_mut().remove_fluid_node(node)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Connects two fluid nodes, potentially merging their networks.
    ///
    /// Validates fluid type compatibility. Syncs caches for factories
    /// affected by network merge.
    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let result = self.host.universe_mut().connect_fluid_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnects two fluid nodes, potentially splitting their network.
    ///
    /// If the disconnection causes a split, pool level and capacity are
    /// distributed proportionally. Syncs caches for factories affected
    /// by network split.
    pub fn disconnect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
        let result = self.host.universe_mut().disconnect_fluid_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Returns the network ref for a fluid node.
    pub fn network_for_fluid_node(&self, node: FluidNodeRef) -> Option<FluidNetworkRef> {
        self.host.universe().network_for_fluid_node(node)
    }

    /// Returns all nodes in a fluid network.
    pub fn fluid_nodes_in_network(&self, network: FluidNetworkRef) -> Vec<FluidNodeId> {
        self.host.universe().fluid_nodes_in_network(network)
    }

    /// Returns all entities attached to a fluid node.
    pub fn entities_on_fluid_node(&self, node: FluidNodeRef) -> Vec<FluidEntityId> {
        self.host.universe().entities_on_fluid_node(node)
    }

    /// Returns all entities in a fluid network (across all nodes).
    pub fn entities_in_fluid_network(&self, network: FluidNetworkRef) -> Vec<FluidEntityId> {
        self.host.universe().entities_in_fluid_network(network)
    }

    /// Returns all fluid network refs currently in use.
    pub fn fluid_network_ids(&self) -> Vec<FluidNetworkRef> {
        self.host.universe().fluid_network_ids()
    }

    // === Fluid Tank Management (Node-based) ===

    /// Adds a tank to a fluid node.
    ///
    /// The tank provides pool capacity to the node's network.
    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        self.host.universe_mut().add_tank(node, capacity)
    }

    /// Removes a tank from its fluid node.
    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        self.host.universe_mut().remove_tank(segment_id, tank_id)
    }

    /// Returns the capacity of a tank.
    pub fn tank_capacity(
        &self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Option<FluidVolume> {
        self.host.universe().tank_capacity(segment_id, tank_id)
    }

    /// Returns the node a tank is attached to.
    pub fn tank_node(&self, segment_id: SegmentId, tank_id: FluidTankId) -> Option<FluidNodeId> {
        self.host.universe().tank_node(segment_id, tank_id)
    }

    // === Fluid Passive Source Management ===

    /// Creates a new passive fluid source with the given production rate.
    ///
    /// Starts unattached. Attach to a fluid node via [`attach_passive_fluid_source`].
    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        self.host
            .universe_mut()
            .add_passive_fluid_source(segment_id, rate)
    }

    /// Removes a passive fluid source. If attached, detaches from its node first.
    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        self.host
            .universe_mut()
            .remove_passive_fluid_source(segment_id, source_id)
    }

    /// Attaches a passive fluid source to a fluid node.
    ///
    /// The source's production rate is immediately applied to the node's network.
    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        self.host
            .universe_mut()
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    /// Detaches a passive fluid source from its fluid node.
    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        self.host
            .universe_mut()
            .detach_passive_fluid_source(segment_id, source_id)
    }

    /// Returns the production rate of a passive fluid source.
    pub fn passive_source_rate(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidRate> {
        self.host
            .universe()
            .passive_source_rate(segment_id, source_id)
    }

    /// Returns the node a passive fluid source is attached to, or `None` if unattached.
    pub fn passive_source_node(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidNodeId> {
        self.host
            .universe()
            .passive_source_node(segment_id, source_id)
    }

    // === Fluid Factory Port Connection ===

    /// Connect a factory's fluid input port to a pipe junction.
    ///
    /// Creates an implicit node internally and connects it to the junction.
    /// Syncs caches for factories affected by network merge.
    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let result =
            self.host
                .universe_mut()
                .connect_fluid_input(factory, input_index, junction)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnect a factory's fluid input port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the buffer from the network.
    /// Syncs caches for factories affected by network split.
    pub fn disconnect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let result = self
            .host
            .universe_mut()
            .disconnect_fluid_input(factory, input_index)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Connect a factory's fluid output port to a pipe junction.
    ///
    /// Creates an implicit node internally and connects it to the junction.
    /// Syncs caches for factories affected by network merge.
    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let result =
            self.host
                .universe_mut()
                .connect_fluid_output(factory, output_index, junction)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnect a factory's fluid output port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the buffer from the network.
    /// Syncs caches for factories affected by network split.
    pub fn disconnect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let result = self
            .host
            .universe_mut()
            .disconnect_fluid_output(factory, output_index)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Connect two factory fluid ports directly (factory-to-factory).
    ///
    /// Creates implicit nodes for both ports and connects them.
    /// Syncs caches for factories affected by network merge.
    pub fn connect_factory_fluid_ports(
        &mut self,
        port_a: FactoryFluidPort,
        port_b: FactoryFluidPort,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let result = self
            .host
            .universe_mut()
            .connect_factory_fluid_ports(port_a, port_b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    // === Storage Access ===

    /// Returns full storage state including raw slot contents.
    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        self.host.universe().storage_info(storage)
    }

    /// Returns the total item count in a storage.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.host.universe().storage_item_count(storage)
    }

    /// Returns the item count for a specific type in a storage.
    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        self.host
            .universe()
            .storage_item_count_by_type(storage, item_type)
    }

    /// Places a stack at a specific slot in a storage (merge or swap).
    pub fn storage_set_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
        stack: Stack,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .storage_set_slot(storage, index, stack)
    }

    /// Removes and returns the stack at a specific slot in a storage.
    pub fn storage_take_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host.universe_mut().storage_take_slot(storage, index)
    }

    /// Moves a stack from one slot to another within a storage.
    pub fn storage_move_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .storage_move_stack(storage, from, to)
    }

    /// Splits items from one slot into another within a storage.
    pub fn storage_split_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        count: u16,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .storage_split_stack(storage, from, count, to)
    }

    /// Pushes multiple stacks into a storage. Returns any stacks that could not fit.
    pub fn storage_push_stacks(
        &mut self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Result<Vec<Stack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .storage_push_stacks(storage, stacks)
    }

    /// Pulls items from a storage as stacks.
    pub fn storage_pull(
        &mut self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Result<Vec<MultiStack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .storage_pull(storage, max_stacks, stack_size)
    }

    /// Sets the extraction mode (FIFO or LIFO) for a storage.
    pub fn set_storage_mode(
        &mut self,
        storage: StorageRef,
        mode: StorageMode,
    ) -> Result<(), SegmentEntityError> {
        self.host.universe_mut().set_storage_mode(storage, mode)
    }

    /// Returns the slot limit config ID for a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        self.host.universe().storage_slot_limit_config_id(storage)
    }

    /// Sets the slot limit config ID for a storage.
    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage: StorageRef,
        config_id: SlotLimitConfigId,
    ) -> Result<(), SegmentEntityError> {
        self.host
            .universe_mut()
            .set_storage_slot_limit_config_id(storage, config_id)
    }

    // === Factory Buffer Access ===

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Uses the cached buffer ID mapping when available (populated via
    /// [`observe_factory`](Self::observe_factory) or
    /// [`set_observed_factories`](Self::set_observed_factories)),
    /// skipping `FactoryArrays` lookup and resolving buffers directly.
    /// Falls back to a full segment lock + `FactoryArrays` path on cache miss.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        if let Some(cache) = self.client.services.buffer_cache(factory.segment)
            && let Some(cached) = cache.get(factory.local)
        {
            let arc = self.host.universe().segment(factory.segment)?;
            let seg = arc.lock().expect("segment lock poisoned");
            return Some(FactoryBufferInfo {
                inputs: cached
                    .inputs
                    .iter()
                    .filter_map(|&id| seg.buffer_slot_info(id))
                    .collect(),
                outputs: cached
                    .outputs
                    .iter()
                    .filter_map(|&id| seg.buffer_slot_info(id))
                    .collect(),
            });
        }
        self.host.universe().factory_buffer_info(factory)
    }

    /// Returns the number of input and output buffer ports for a factory.
    ///
    /// Uses the cached buffer ID mapping when available (populated via
    /// [`observe_factory`](Self::observe_factory) or
    /// [`set_observed_factories`](Self::set_observed_factories)),
    /// falling back to a segment lock if not cached.
    ///
    /// Returns `(input_count, output_count)`, or `None` if the factory doesn't exist.
    pub fn factory_buffer_port_count(&self, factory: FactoryRef) -> Option<(usize, usize)> {
        // Try cache first (no segment lock needed)
        if let Some(cache) = self.client.services.buffer_cache(factory.segment)
            && let Some(cached) = cache.get(factory.local)
        {
            return Some((cached.inputs.len(), cached.outputs.len()));
        }
        // Cache miss — fall back to segment lock
        let info = self.host.universe().factory_buffer_info(factory)?;
        Some((info.inputs.len(), info.outputs.len()))
    }

    /// Resolves a [`FactoryBufferPort`] to raw buffer info for a single port.
    ///
    /// Uses the cached buffer ID mapping when available (populated via
    /// [`observe_factory`](Self::observe_factory)), resolving only the
    /// requested buffer instead of building the full [`FactoryBufferInfo`].
    /// Returns `None` if the factory doesn't exist or the port index is out
    /// of range.
    pub fn factory_buffer_slot_info(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
    ) -> Option<BufferSlotInfo> {
        if let Some(cache) = self.client.services.buffer_cache(factory.segment)
            && let Some(cached) = cache.get(factory.local)
        {
            let buffer_id = match port {
                FactoryBufferPort::Input(idx) => *cached.inputs.get(idx)?,
                FactoryBufferPort::Output(idx) => *cached.outputs.get(idx)?,
            };
            let arc = self.host.universe().segment(factory.segment)?;
            let seg = arc.lock().expect("segment lock poisoned");
            return seg.buffer_slot_info(buffer_id);
        }
        // Cache miss — build full info and extract the requested slot
        let info = self.host.universe().factory_buffer_info(factory)?;
        match port {
            FactoryBufferPort::Input(idx) => info.inputs.into_iter().nth(idx),
            FactoryBufferPort::Output(idx) => info.outputs.into_iter().nth(idx),
        }
    }

    /// Pushes a stack into a factory's connection buffer. Respects the buffer's item filter.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Returns the number of items that could not fit (0 = fully accepted).
    pub fn factory_buffer_push(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Result<u16, SegmentEntityError> {
        self.host
            .universe_mut()
            .factory_buffer_push(factory, port, stack)
    }

    /// Pulls items from a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Returns the pulled Stack, or inner None if the buffer is empty.
    pub fn factory_buffer_pull(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        count: u16,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host
            .universe_mut()
            .factory_buffer_pull(factory, port, count)
    }

    // === Power Mutation Methods ===

    /// Attach a powered entity to a power node, syncing the factory cache immediately.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeRef,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        let result = self
            .host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .attach_to_power_node(entity, node)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.sync_factory_cache_for_ref(factory_ref);
        Ok(result)
    }

    /// Detach entity from power, syncing the factory cache immediately.
    pub fn detach_from_power(
        &mut self,
        world: WorldId,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        let result = self
            .host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .detach_from_power(entity)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.sync_factory_cache_for_ref(factory_ref);
        Ok(result)
    }

    /// Connect two power nodes (may merge networks), syncing affected factory caches.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        if a.world != b.world {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        let result = self
            .host
            .universe_mut()
            .world_mut(a.world)
            .expect("world not found")
            .connect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnect two power nodes (may split networks), syncing affected factory caches.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        if a.world != b.world {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        let result = self
            .host
            .universe_mut()
            .world_mut(a.world)
            .expect("world not found")
            .disconnect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Adds a new power node in the specified world.
    pub fn add_power_node(&mut self, world: WorldId) -> PowerNodeRef {
        let local = self
            .host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_power_node();
        PowerNodeRef::new(world, local)
    }

    /// Removes a power node and all its connections.
    pub fn remove_power_node(&mut self, node: PowerNodeRef) -> Result<(), PowerNodeError> {
        self.host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .remove_power_node(node)
    }

    /// Creates a new passive generator with the given output rate in the specified world.
    pub fn add_passive_generator(
        &mut self,
        world: WorldId,
        output_per_tick: CompactPower,
    ) -> PassiveGeneratorId {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator. If attached, detaches from its network first.
    pub fn remove_passive_generator(
        &mut self,
        world: WorldId,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .attach_passive_generator(id, node)
    }

    /// Detaches a passive generator from its power node.
    pub fn detach_passive_generator(
        &mut self,
        world: WorldId,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .detach_passive_generator(id)
    }

    // === Energy Buffer Management ===

    /// Creates a new energy buffer with the given capacity (Joules).
    pub fn add_energy_buffer(&mut self, world: WorldId, capacity: CompactEnergy) -> EnergyBufferId {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_energy_buffer(capacity)
    }

    /// Removes an energy buffer. If attached, detaches first.
    pub fn remove_energy_buffer(
        &mut self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .remove_energy_buffer(id)
    }

    /// Attaches an energy buffer to a power node.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeRef,
    ) -> Result<(), EnergyBufferError> {
        self.host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .attach_energy_buffer(id, node)
    }

    /// Detaches an energy buffer from its power node.
    pub fn detach_energy_buffer(
        &mut self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .detach_energy_buffer(id)
    }

    /// Returns info about an energy buffer.
    pub fn energy_buffer_info(
        &self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Option<EnergyBufferInfo> {
        self.host
            .universe()
            .world(world)
            .and_then(|w| w.energy_buffer_info(id))
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(
        &self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Option<CompactEnergy> {
        self.host
            .universe()
            .world(world)
            .and_then(|w| w.energy_buffer_charge(id))
    }

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    /// Creates a new passive consumer with the given drain rate.
    pub fn add_passive_consumer(
        &mut self,
        world: WorldId,
        power: CompactPower,
    ) -> PassiveConsumerId {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_passive_consumer(power)
    }

    /// Removes a passive consumer.
    pub fn remove_passive_consumer(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .remove_passive_consumer(id)
    }

    /// Attaches a passive consumer to a power node.
    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .attach_passive_consumer(id, node)
    }

    /// Detaches a passive consumer from its power node.
    pub fn detach_passive_consumer(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .detach_passive_consumer(id)
    }

    /// Updates the drain rate of a passive consumer.
    pub fn set_passive_consumer_power(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
        power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .set_passive_consumer_power(id, power)
    }

    /// Returns info about a passive consumer.
    pub fn passive_consumer_info(
        &self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Option<PassiveConsumerInfo> {
        self.host
            .universe()
            .world(world)
            .and_then(|w| w.passive_consumer_info(id))
    }

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    /// Creates a new active power buffer in the specified world.
    pub fn add_active_power_buffer(
        &mut self,
        world: WorldId,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    pub fn remove_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        let result = self
            .host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .remove_active_power_buffer(id);
        if result.is_ok() {
            self.client.services.unobserve_active_power_buffer(id);
            self.client
                .services
                .active_power_buffer_cache_mut()
                .remove(id);
        }
        result
    }

    /// Attaches an active power buffer to a power node.
    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.host
            .universe_mut()
            .world_mut(node.world)
            .expect("world not found")
            .attach_active_power_buffer(id, node)
    }

    /// Detaches an active power buffer from its power node.
    pub fn detach_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .detach_active_power_buffer(id)
    }

    /// Drains energy from an active power buffer.
    ///
    /// Returns `Ok(())` if the full amount was consumed. Re-syncs the
    /// observation cache so interpolation starts from the new charge level.
    pub fn drain_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        let result = self
            .host
            .universe_mut()
            .world_mut(world)
            .expect("world not found")
            .drain_active_power_buffer(id, amount);
        if result.is_ok() {
            {
                let tick = self.host.universe().current_tick();
                let universe = self.host.universe();
                self.client
                    .services
                    .sync_single_active_power_buffer(id, universe, tick);
            }
        }
        result
    }

    /// Returns info about an active power buffer.
    pub fn active_power_buffer_info(
        &self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        self.host
            .universe()
            .world(world)
            .and_then(|w| w.active_power_buffer_info(id))
    }

    /// Returns the current charge of an active power buffer.
    pub fn active_power_buffer_charge(
        &self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Option<CompactEnergy> {
        self.host
            .universe()
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(id))
    }

    // === Active Power Buffer Cache ===

    /// Returns a reference to the active power buffer cache.
    ///
    /// Query entries with [`RenderTick`] for sub-tick charge interpolation:
    /// ```ignore
    /// if let Some(entry) = client.active_power_buffer_cache().get(buffer_id) {
    ///     let fill = entry.fill_ratio(render_tick);  // Option<f32>, 0.0-1.0
    ///     let charge = entry.charge(render_tick);     // f32, Joules
    /// }
    /// ```
    pub fn active_power_buffer_cache(
        &self,
    ) -> &EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry> {
        self.client.services.active_power_buffer_cache()
    }

    /// Sets the active power buffers to observe (replaces current set).
    ///
    /// Immediately syncs cache entries for all observed buffers.
    pub fn set_observed_active_power_buffers(&mut self, ids: &[ActivePowerBufferId]) {
        self.client.services.set_observed_active_power_buffers(ids);
        let tick = self.host.universe().current_tick();
        self.client
            .services
            .sync_active_power_buffers(self.host.universe(), tick);
    }

    /// Adds an active power buffer to the observation set.
    ///
    /// Immediately syncs the cache entry.
    pub fn observe_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.client.services.observe_active_power_buffer(id);
        self.client.services.sync_single_active_power_buffer(
            id,
            self.host.universe(),
            self.host.universe().current_tick(),
        );
    }

    /// Removes an active power buffer from the observation set.
    pub fn unobserve_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.client.services.unobserve_active_power_buffer(id);
    }

    /// Syncs a single factory's cache entry with up-to-date satisfaction values.
    fn sync_factory_cache_for_ref(&mut self, factory_ref: FactoryRef) {
        self.sync_factory_caches_batch(&[factory_ref]);
    }

    /// Syncs factory cache entries for a batch of factories.
    ///
    /// Collects network satisfactions once, groups factories by segment,
    /// and locks each segment once to avoid redundant work.
    fn sync_factory_caches_batch(&mut self, factories: &[FactoryRef]) {
        if factories.is_empty() {
            return;
        }

        // Collect satisfactions once for the entire batch — group factories
        // by their owning world so we use the right per-world satisfaction slice.
        // For the common single-world case this collapses to one call.
        let universe = self.host.universe_mut();
        let world_id = universe.sole_world().unwrap();
        let power_satisfactions = universe.collect_network_satisfactions(world_id);

        // Group factory IDs by segment to minimize segment locks
        let mut by_segment: HashMap<SegmentId, Vec<FactoryId>> = HashMap::new();
        for &factory_ref in factories {
            by_segment
                .entry(factory_ref.segment)
                .or_default()
                .push(factory_ref.local);
        }

        for (segment_id, factory_ids) in by_segment {
            if let Some(segment_arc) = self.host.universe_mut().segment(segment_id) {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.set_network_satisfactions(&power_satisfactions);
                for &factory_id in &factory_ids {
                    self.client.services.sync_factory(
                        factory_id,
                        segment_id,
                        &segment,
                        segment.current_tick(),
                    );
                }
            }
        }
    }

    // === Render Cache Access ===

    /// Returns a reference to the belt cache for a segment.
    pub fn belt_cache(&self, segment: SegmentId) -> Option<&LocalBeltCache> {
        self.client.services.belt_cache(segment)
    }

    /// Returns a mutable reference to the belt cache for a segment.
    pub fn belt_cache_mut(&mut self, segment: SegmentId) -> Option<&mut LocalBeltCache> {
        self.client.services.belt_cache_mut(segment)
    }

    /// Returns a reference to the factory cache for a segment.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        self.client.services.factory_cache(segment)
    }

    /// Returns a mutable reference to the factory cache for a segment.
    pub fn factory_cache_mut(
        &mut self,
        segment: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryCacheEntry>> {
        self.client.services.factory_cache_mut(segment)
    }

    /// Returns a reference to the fluid buffer cache for a segment.
    pub fn fluid_buffer_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FluidBufferCacheEntry>> {
        self.client.services.fluid_buffer_cache(segment)
    }

    /// Returns a mutable reference to the fluid buffer cache for a segment.
    pub fn fluid_buffer_cache_mut(
        &mut self,
        segment: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FluidBufferCacheEntry>> {
        self.client.services.fluid_buffer_cache_mut(segment)
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Immediately syncs cache entries for all observed factories from the segment,
    /// so that factories which never wake (e.g. no-recipe) have correct state.
    pub fn set_observed_factories(&mut self, segment: SegmentId, ids: &[FactoryId]) {
        self.client.services.set_observed_factories(segment, ids);
        self.sync_observed_factories(segment);
    }

    /// Adds a factory to the observation set.
    ///
    /// Immediately syncs the cache entry from the segment so the factory has
    /// correct state even if it never wakes (e.g. no-recipe).
    pub fn observe_factory(&mut self, segment: SegmentId, id: FactoryId) {
        self.client.services.observe_factory(segment, id);
        self.sync_single_factory(segment, id);
    }

    /// Removes a factory from the observation set.
    ///
    /// Also clears the factory's buffer ID cache entry.
    pub fn unobserve_factory(&mut self, segment: SegmentId, id: FactoryId) {
        self.client.services.unobserve_factory(segment, id);
        self.client
            .services
            .invalidate_factory_buffer_cache(segment, id);
    }

    /// Returns observed factory IDs for a segment.
    pub fn observed_factories(&self, segment: SegmentId) -> Option<&[FactoryId]> {
        self.client.services.observed_factories(segment)
    }

    /// Cleans up stale entries from the factory cache.
    pub fn cleanup_factory_cache(&mut self, segment: SegmentId) {
        self.client.services.cleanup_factory_cache(segment);
    }

    // === Segment Management ===

    /// Removes a segment from the universe.
    ///
    /// Clears all render caches for the segment and unregisters factory power
    /// consumers from power networks.
    ///
    /// Returns `true` if the segment was removed, `false` if it didn't exist.
    pub fn remove_segment(&mut self, segment_id: SegmentId) -> bool {
        if !self.host.universe_mut().remove_segment(segment_id) {
            return false;
        }
        self.client.services.remove_segment(segment_id);
        true
    }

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

    /// Sets coordinates for a drone station.
    pub fn set_station_coords(&mut self, station: StationRef, coords: GlobalPosition) {
        self.host.universe_mut().set_station_coords(station, coords);
    }

    /// Returns the coordinates of a station, if the segment and station exist.
    pub fn station_coords(&self, station: StationRef) -> Option<GlobalPosition> {
        self.host.universe().station_coords(station)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.host.universe().drone_network_count()
    }

    /// Sets the total drone count for a station.
    ///
    /// Adjusts available drones by the delta. Returns the previous total count.
    pub fn set_station_drone_count(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        self.host
            .universe_mut()
            .set_station_drone_count(station, mode, count)
    }

    /// Returns a full snapshot of station state, including config, energy,
    /// slot contents, and drone counts.
    pub fn station_info(&self, station: StationRef) -> Option<StationInfo> {
        self.host.universe().station_info(station)
    }

    /// Returns the number of stations in a segment.
    pub fn station_count(&self, segment_id: SegmentId) -> Option<usize> {
        self.host.universe().station_count(segment_id)
    }

    /// Returns the current energy level of a station's power buffer.
    pub fn station_energy_level(&self, station: StationRef) -> Option<CompactEnergy> {
        self.host.universe().station_energy_level(station)
    }

    /// Returns `(available, in_flight, total)` drone counts for a station and transport mode.
    pub fn station_drone_counts(
        &self,
        station: StationRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        self.host.universe().station_drone_counts(station, mode)
    }

    /// Adds items to a station slot. Returns the new item count.
    /// Wakes the station so it can dispatch new deliveries.
    pub fn station_slot_add_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        self.host
            .universe_mut()
            .station_slot_add_items(station, slot, quantity)
    }

    /// Removes items from a station slot. Returns the number of items actually removed.
    /// Wakes the station so it can accept new deliveries.
    pub fn station_slot_remove_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        self.host
            .universe_mut()
            .station_slot_remove_items(station, slot, quantity)
    }

    /// Adds drones to a station for the given transport mode.
    /// Returns the new total drone count. Wakes the station.
    pub fn add_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Option<u16> {
        self.host
            .universe_mut()
            .add_station_drones(station, mode, count)
    }

    /// Removes available drones from a station.
    /// Returns the new total drone count.
    pub fn remove_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        self.host
            .universe_mut()
            .remove_station_drones(station, mode, count)
    }

    // === Private Implementation ===

    /// Syncs all observed factory cache entries from the segment.
    ///
    /// Ensures every observed factory has a cache entry populated with real
    /// segment data, not defaults. This is important for factories that never
    /// wake (e.g. no-recipe), which would otherwise never get synced.
    fn sync_single_factory(&mut self, segment_id: SegmentId, factory_id: FactoryId) {
        let Some(segment_arc) = self.host.universe_mut().segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();

        if let Some(cache) = self.client.services.factory_cache_mut(segment_id) {
            let entry = cache.get_or_create(factory_id);
            entry.sync(factory_id, &segment, tick);
        }
        if let Some(cache) = self.client.services.fluid_buffer_cache_mut(segment_id)
            && cache.is_observed(factory_id)
        {
            let entry = cache.get_or_create(factory_id);
            entry.sync(factory_id, &segment, tick);
        }

        self.client
            .services
            .populate_buffer_cache(segment_id, factory_id, &segment);
    }

    fn sync_observed_factories(&mut self, segment_id: SegmentId) {
        let Some(segment_arc) = self.host.universe_mut().segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();

        // Collect observed IDs first, then sync all caches
        let observed: Vec<FactoryId> = self
            .client
            .services
            .factory_cache(segment_id)
            .map(|c| c.observed().to_vec())
            .unwrap_or_default();

        if let Some(cache) = self.client.services.factory_cache_mut(segment_id) {
            for &id in &observed {
                let entry = cache.get_or_create(id);
                entry.sync(id, &segment, tick);
            }
        }
        if let Some(cache) = self.client.services.fluid_buffer_cache_mut(segment_id) {
            for &id in &observed {
                if cache.is_observed(id) {
                    let entry = cache.get_or_create(id);
                    entry.sync(id, &segment, tick);
                }
            }
        }

        // Populate buffer caches for observed factories
        for &id in &observed {
            self.client
                .services
                .populate_buffer_cache(segment_id, id, &segment);
        }
    }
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
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    if !commit.removed_belts.is_empty()
        && let Some(cache) = services.belt_cache_mut(segment_id)
    {
        for &belt_id in &commit.removed_belts {
            cache.remove(belt_id);
        }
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
        self.client
            .services
            .sync_active_power_buffers(self.universe, self.universe.current_tick());
        sync_span.exit();
    }
}

/// Disjoint-field helper so callers inside `ClientView` methods can invoke
/// it without a coarse `&mut self` borrow.
fn apply_commit_cache_effects_impl(
    universe: &mut Universe,
    services: &mut ClientServices,
    segment_id: SegmentId,
    commit: &CommitResult,
) {
    prune_commit_caches(services, segment_id, commit);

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
