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
//! ## Offline Mode
//!
//! For single-player games with no network:
//!
//! ```ignore
//! let mut client = ClientSubsystem::new_offline();
//!
//! // Add segments and power networks directly
//! client.insert_segment(segment_id, segment);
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
pub use factory_core::world::{AddSegmentError, InsertError, SegmentEntityError};
pub use factory_types::{ResearchContribution, ResearchTypeId};

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use factory_core::logistics::StorageMode;
use factory_core::power::PowerNetwork;
use factory_core::world::segment::Segment;
use factory_core::world::{World, WorldSnapshot};
use factory_protocol::DroneFlightSchedule;
use factory_protocol::mutation::{
    AppliedMutation, CommitMode, MutationErrorKind, MutationOp, MutationRejected, MutationRequest,
    MutationScheduled,
};
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, Coordinates, DroneNetworkId, EnergyBufferId,
    FactoryFluidPort, FactoryId, FactoryRef, FluidEntityId, FluidNetworkRef, FluidNodeId,
    FluidNodeRef, FluidRate, FluidTankId, FluidVolume, ItemType, PassiveConsumerId,
    PassiveFluidSourceId, PassiveGeneratorId, PowerNetworkId, PowerNodeId, PoweredEntityId,
    RouterRef, SegmentId, SlotLimitConfigId, StationRef, StationSlotId, StorageRef, Ticks,
    TransportCostConfigId, TransportMode,
};
use tracing::info;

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
    },
    /// Received a mutation scheduled broadcast from server.
    ReceiveMutationScheduled(MutationScheduled),
    /// Received a mutation rejection from server (for our request).
    ReceiveMutationRejected(MutationRejected),
    /// Received a full world snapshot from server (initial sync or resync).
    ReceiveWorldSnapshot {
        snapshot: Box<WorldSnapshot>,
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
}

/// Owns a `SimHost` plus a `ClientSubsystem` sidecar. Top-level container
/// for networked and offline client deployments; sole owner of `World` on
/// the client side.
pub struct NetworkedClient {
    host: factory_core::SimHost,
    client: ClientSubsystem,
}

/// Transient bundle of disjoint `&mut` borrows into a `ClientSubsystem` plus a
/// `World` borrowed from an external `SimHost`. Methods that need to mutate
/// `World` and `ClientSubsystem` fields (caches, scheduled mutations, etc.) at
/// the same time live here instead of on `ClientSubsystem`, so the borrow
/// checker can see the two borrows as disjoint fields of the view.
///
/// Constructed by `NetworkedClient::view_mut` (and in the future by
/// `ListenHost`), which owns the `SimHost` and hands out the `&mut World`.
/// Internal helpers called from multiple `ClientView` methods take disjoint
/// field parameters directly (`&mut World`, `&mut ClientServices`, …) as
/// free functions to avoid coarse `&mut self` reborrows.
pub struct ClientView<'a> {
    world: &'a mut World,
    client: &'a mut ClientSubsystem,
}

impl NetworkedClient {
    /// Creates a new networked client (starts in `AwaitingWelcome` state).
    pub fn new() -> Self {
        Self {
            host: factory_core::SimHost::new(World::new()),
            client: ClientSubsystem {
                services: ClientServices::new(),
                state: ClientState::AwaitingWelcome,
                pending_segments: Vec::new(),
                pending_requests: HashMap::new(),
                scheduled_mutations: BTreeMap::new(),
                next_request_id: 0,
            },
        }
    }

    /// Creates a new offline/self-hosted client (starts in `Running` state).
    pub fn new_offline() -> Self {
        Self {
            host: factory_core::SimHost::new(World::new()),
            client: ClientSubsystem {
                services: ClientServices::new(),
                state: ClientState::Running,
                pending_segments: Vec::new(),
                pending_requests: HashMap::new(),
                scheduled_mutations: BTreeMap::new(),
                next_request_id: 0,
            },
        }
    }

    /// Returns a transient `ClientView` bundling `&mut World` with the sidecar.
    pub fn view_mut(&mut self) -> ClientView<'_> {
        ClientView {
            world: self.host.world_mut(),
            client: &mut self.client,
        }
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
        self.host.world().current_tick()
    }

    // -------------------------------------------------------------------------
    // Research
    // -------------------------------------------------------------------------

    /// Drains all accumulated research points, resetting the accumulator.
    pub fn drain_research(&mut self) -> DenseMap<ResearchTypeId, u64> {
        self.host.world_mut().drain_research()
    }

    /// Returns the current accumulated research points without draining.
    pub fn research_accumulated(&self) -> &DenseMap<ResearchTypeId, u64> {
        self.host.world().research_accumulated()
    }

    /// Returns accumulated points for a specific research type.
    pub fn research_points(&self, research_type: ResearchTypeId) -> u64 {
        self.host.world().research_points(research_type)
    }

    // -------------------------------------------------------------------------
    // Research Caps
    // -------------------------------------------------------------------------

    /// Sets a cap for a research type. Factories producing that type are
    /// output-blocked when accumulated >= cap.
    pub fn set_research_cap(&mut self, rt: ResearchTypeId, cap: u64) {
        self.host.world_mut().set_research_cap(rt, cap);
    }

    /// Removes a cap for a research type, unblocking any blocked factories.
    pub fn remove_research_cap(&mut self, rt: ResearchTypeId) {
        self.host.world_mut().remove_research_cap(rt);
    }

    /// Returns the cap for a research type, or None if uncapped.
    pub fn research_cap(&self, rt: ResearchTypeId) -> Option<u64> {
        self.host.world().research_cap(rt)
    }

    /// Returns all research caps.
    pub fn research_caps(&self) -> &DenseMap<ResearchTypeId, u64> {
        self.host.world().research_caps()
    }

    /// Returns true if a research type is currently at or above its cap.
    pub fn is_research_capped(&self, rt: ResearchTypeId) -> bool {
        self.host.world().is_research_capped(rt)
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        self.host.world()
    }

    /// Returns a copy of the stack size configuration.
    pub fn stack_size_config(&self) -> StackSizeConfig {
        self.host.world().stack_size_config().clone()
    }

    /// Replaces the stack size configuration.
    ///
    /// Avoids handing out `&mut StackSizeConfig` which would hold a
    /// `&mut ClientSubsystem` borrow and block `tick()` for the reference's
    /// lifetime.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.host.world_mut().set_stack_size_config(config);
    }

    /// Registers a new slot limit config and returns its ID.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.host.world_mut().add_slot_limit_config(config)
    }

    /// Returns a copy of the slot limit config for the given ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<SlotLimitConfig> {
        self.host.world().slot_limit_config(id).cloned()
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    pub fn set_slot_limit_config(
        &mut self,
        id: SlotLimitConfigId,
        config: SlotLimitConfig,
    ) -> bool {
        self.host.world_mut().set_slot_limit_config(id, config)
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
                initial_tick: _, // TODO(netcode): Use initial_tick to sync world tick counter on mid-session join
            } => self.handle_welcome(assigned_segments),
            ClientInput::LoadSegment {
                segment_id,
                segment,
            } => self.handle_load_segment(segment_id, *segment),
            ClientInput::ReceiveTick {
                tick,
                incoming_flights,
                mutations_applied,
            } => self.handle_tick(tick, incoming_flights, mutations_applied),
            ClientInput::ReceiveMutationScheduled(scheduled) => {
                self.handle_mutation_scheduled(scheduled)
            }
            ClientInput::ReceiveMutationRejected(rejected) => {
                self.handle_mutation_rejected(rejected)
            }
            ClientInput::ReceiveWorldSnapshot {
                snapshot,
                pending_mutations,
            } => self.handle_world_snapshot(*snapshot, pending_mutations),
            ClientInput::Disconnected => {
                self.client.state = ClientState::Disconnected;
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

    /// Adds a segment with an auto-generated ID.
    ///
    /// Use this in offline mode for setup. In networked mode, use the
    /// `ReceiveWelcome` + `LoadSegment` protocol instead.
    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        self.host.world_mut().add_segment(segment)
    }

    /// Inserts a segment with a specific ID (for client sync with server-assigned IDs).
    ///
    /// Prefer [`add_segment()`](Self::add_segment) for offline/single-player mode.
    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.host.world_mut().insert_segment(id, segment)
    }

    /// Directly adds a power network to the client's world.
    ///
    /// Use this in offline mode for setup.
    pub fn add_power_network(
        &mut self,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.host.world_mut().insert_power_network(id, network)
    }

    /// Mutates a segment and automatically prunes caches for removed entities.
    ///
    /// This is the preferred way to mutate segments from game code. It wraps
    /// [`World::mutate_segment()`] and handles:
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
        self.host.world().segment(id)
    }

    // === Entity Query Methods ===

    /// Returns connection topology info for a router.
    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        self.host.world().router_info(router)
    }

    /// Returns the current status of a factory (producing, stalled, idle, etc.).
    pub fn factory_status(&self, factory: FactoryRef) -> Option<FactoryStatus> {
        self.host.world().factory_status(factory)
    }

    /// Returns the power satisfaction ratio for a factory (0-1024, where 1024 = 100%).
    pub fn factory_satisfaction(&self, factory: FactoryRef) -> Option<u64> {
        self.host.world().factory_satisfaction(factory)
    }

    /// Returns which power network a factory is connected to.
    pub fn factory_power_network(&self, factory: FactoryRef) -> Option<PowerNetworkId> {
        self.host.world().factory_power_network(factory)
    }

    /// Returns full network stats for a factory's power network.
    pub fn factory_network_stats(&self, factory: FactoryRef) -> Option<NetworkStats> {
        self.host.world().factory_network_stats(factory)
    }

    /// Returns the actual joules delivered per tick to a factory.
    ///
    /// This is the absolute energy amount, unlike satisfaction which is a ratio.
    pub fn factory_power_delivered(&self, factory: FactoryRef) -> Option<u64> {
        self.host.world().factory_power_delivered(factory)
    }

    // === Segment Queries ===

    /// Returns the number of factories in a segment.
    pub fn factory_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.world().factory_count(segment)
    }

    /// Returns the number of alive belts in a segment.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.world().belt_count(segment)
    }

    /// Returns the number of storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.world().storage_count(segment)
    }

    /// Returns the number of alive routers in a segment.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        self.host.world().router_count(segment)
    }

    // === Power Network Queries ===

    /// Returns the power satisfaction ratio for a network (0-1024, where 1024 = 100%).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.host.world().power_satisfaction(network_id)
    }

    /// Returns full stats for a power network (production, consumption, satisfaction, capacity).
    pub fn network_stats(&self, network_id: PowerNetworkId) -> Option<NetworkStats> {
        self.host.world().network_stats(network_id)
    }

    /// Returns network stats for the network containing a specific power node.
    pub fn power_node_stats(&self, node_id: PowerNodeId) -> Option<NetworkStats> {
        self.host.world().power_node_stats(node_id)
    }

    /// Returns the network ID that contains a specific power node.
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId> {
        self.host.world().network_for_node(node)
    }

    /// Returns the network ID that a powered entity is attached to.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId> {
        self.host.world().network_for_entity(entity)
    }

    /// Returns all power nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> Vec<PowerNodeId> {
        self.host.world().nodes_in_network(network)
    }

    /// Returns all powered entities attached to a specific power node.
    pub fn entities_on_node(&self, node: PowerNodeId) -> Vec<PoweredEntityId> {
        self.host.world().entities_on_node(node)
    }

    /// Returns the number of power networks.
    pub fn power_network_count(&self) -> usize {
        self.host.world().power_network_count()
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
        self.host.world_mut().flush_fluid_network(network)
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.host.world().fluid_network_count()
    }

    /// Returns the fluid satisfaction ratio for a network (0-1024, where 1024 = 100%).
    pub fn fluid_satisfaction(&self, network: FluidNetworkRef) -> u64 {
        self.host.world().fluid_satisfaction(network)
    }

    /// Returns the pool level and capacity for a fluid network.
    pub fn fluid_pool_level(&self, network: FluidNetworkRef) -> Option<(FluidVolume, FluidVolume)> {
        self.host.world().fluid_pool_level(network)
    }

    /// Returns full stats for a fluid network.
    pub fn fluid_network_stats(&self, network: FluidNetworkRef) -> Option<FluidNetworkStats> {
        self.host.world().fluid_network_stats(network)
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
        self.host.world_mut().add_fluid_node(segment_id)
    }

    /// Removes a fluid node and all its connections.
    ///
    /// Requires all entities to be detached first (returns error otherwise).
    /// Syncs caches for factories affected by any resulting network splits.
    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let result = self.host.world_mut().remove_fluid_node(node)?;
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
        let result = self.host.world_mut().connect_fluid_nodes(a, b)?;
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
        let result = self.host.world_mut().disconnect_fluid_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Returns the network ref for a fluid node.
    pub fn network_for_fluid_node(&self, node: FluidNodeRef) -> Option<FluidNetworkRef> {
        self.host.world().network_for_fluid_node(node)
    }

    /// Returns all nodes in a fluid network.
    pub fn fluid_nodes_in_network(&self, network: FluidNetworkRef) -> Vec<FluidNodeId> {
        self.host.world().fluid_nodes_in_network(network)
    }

    /// Returns all entities attached to a fluid node.
    pub fn entities_on_fluid_node(&self, node: FluidNodeRef) -> Vec<FluidEntityId> {
        self.host.world().entities_on_fluid_node(node)
    }

    /// Returns all entities in a fluid network (across all nodes).
    pub fn entities_in_fluid_network(&self, network: FluidNetworkRef) -> Vec<FluidEntityId> {
        self.host.world().entities_in_fluid_network(network)
    }

    /// Returns all fluid network refs currently in use.
    pub fn fluid_network_ids(&self) -> Vec<FluidNetworkRef> {
        self.host.world().fluid_network_ids()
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
        self.host.world_mut().add_tank(node, capacity)
    }

    /// Removes a tank from its fluid node.
    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        self.host.world_mut().remove_tank(segment_id, tank_id)
    }

    /// Returns the capacity of a tank.
    pub fn tank_capacity(
        &self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Option<FluidVolume> {
        self.host.world().tank_capacity(segment_id, tank_id)
    }

    /// Returns the node a tank is attached to.
    pub fn tank_node(&self, segment_id: SegmentId, tank_id: FluidTankId) -> Option<FluidNodeId> {
        self.host.world().tank_node(segment_id, tank_id)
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
            .world_mut()
            .add_passive_fluid_source(segment_id, rate)
    }

    /// Removes a passive fluid source. If attached, detaches from its node first.
    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        self.host
            .world_mut()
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
            .world_mut()
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    /// Detaches a passive fluid source from its fluid node.
    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        self.host
            .world_mut()
            .detach_passive_fluid_source(segment_id, source_id)
    }

    /// Returns the production rate of a passive fluid source.
    pub fn passive_source_rate(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidRate> {
        self.host.world().passive_source_rate(segment_id, source_id)
    }

    /// Returns the node a passive fluid source is attached to, or `None` if unattached.
    pub fn passive_source_node(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidNodeId> {
        self.host.world().passive_source_node(segment_id, source_id)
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
        let result = self
            .host
            .world_mut()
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
            .world_mut()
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
        let result = self
            .host
            .world_mut()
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
            .world_mut()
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
            .world_mut()
            .connect_factory_fluid_ports(port_a, port_b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    // === Storage Access ===

    /// Returns full storage state including raw slot contents.
    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        self.host.world().storage_info(storage)
    }

    /// Returns the total item count in a storage.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.host.world().storage_item_count(storage)
    }

    /// Returns the item count for a specific type in a storage.
    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        self.host
            .world()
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
            .world_mut()
            .storage_set_slot(storage, index, stack)
    }

    /// Removes and returns the stack at a specific slot in a storage.
    pub fn storage_take_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host.world_mut().storage_take_slot(storage, index)
    }

    /// Moves a stack from one slot to another within a storage.
    pub fn storage_move_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.host.world_mut().storage_move_stack(storage, from, to)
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
            .world_mut()
            .storage_split_stack(storage, from, count, to)
    }

    /// Pushes multiple stacks into a storage. Returns any stacks that could not fit.
    pub fn storage_push_stacks(
        &mut self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Result<Vec<Stack>, SegmentEntityError> {
        self.host.world_mut().storage_push_stacks(storage, stacks)
    }

    /// Pulls items from a storage as stacks.
    pub fn storage_pull(
        &mut self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Result<Vec<MultiStack>, SegmentEntityError> {
        self.host
            .world_mut()
            .storage_pull(storage, max_stacks, stack_size)
    }

    /// Sets the extraction mode (FIFO or LIFO) for a storage.
    pub fn set_storage_mode(
        &mut self,
        storage: StorageRef,
        mode: StorageMode,
    ) -> Result<(), SegmentEntityError> {
        self.host.world_mut().set_storage_mode(storage, mode)
    }

    /// Returns the slot limit config ID for a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        self.host.world().storage_slot_limit_config_id(storage)
    }

    /// Sets the slot limit config ID for a storage.
    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage: StorageRef,
        config_id: SlotLimitConfigId,
    ) -> Result<(), SegmentEntityError> {
        self.host
            .world_mut()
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
            let arc = self.host.world().segment(factory.segment)?;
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
        self.host.world().factory_buffer_info(factory)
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
        let info = self.host.world().factory_buffer_info(factory)?;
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
            let arc = self.host.world().segment(factory.segment)?;
            let seg = arc.lock().expect("segment lock poisoned");
            return seg.buffer_slot_info(buffer_id);
        }
        // Cache miss — build full info and extract the requested slot
        let info = self.host.world().factory_buffer_info(factory)?;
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
            .world_mut()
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
            .world_mut()
            .factory_buffer_pull(factory, port, count)
    }

    // === Power Mutation Methods ===

    /// Attach a powered entity to a power node, syncing the factory cache immediately.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        let result = self.host.world_mut().attach_to_power_node(entity, node)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.sync_factory_cache_for_ref(factory_ref);
        Ok(result)
    }

    /// Detach entity from power, syncing the factory cache immediately.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        let result = self.host.world_mut().detach_from_power(entity)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        self.sync_factory_cache_for_ref(factory_ref);
        Ok(result)
    }

    /// Connect two power nodes (may merge networks), syncing affected factory caches.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let result = self.host.world_mut().connect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnect two power nodes (may split networks), syncing affected factory caches.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let result = self.host.world_mut().disconnect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Adds a new power node. Returns the node ID.
    ///
    /// The node is created in its own singleton network.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        self.host.world_mut().add_power_node()
    }

    /// Removes a power node and all its connections.
    ///
    /// Attached entities become unpowered. May cause network splits.
    pub fn remove_power_node(&mut self, node_id: PowerNodeId) -> Result<(), PowerNodeError> {
        self.host.world_mut().remove_power_node(node_id)
    }

    /// Creates a new passive generator with the given output rate.
    ///
    /// Starts unattached. Attach to a power node via [`attach_passive_generator`].
    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.host.world_mut().add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator. If attached, detaches from its network first.
    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.host.world_mut().remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    ///
    /// The generator's output is immediately applied to the node's network.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.host.world_mut().attach_passive_generator(id, node)
    }

    /// Detaches a passive generator from its power node.
    pub fn detach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.host.world_mut().detach_passive_generator(id)
    }

    // === Energy Buffer Management ===

    /// Creates a new energy buffer with the given capacity (Joules).
    /// Starts empty and unattached.
    pub fn add_energy_buffer(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        self.host.world_mut().add_energy_buffer(capacity)
    }

    /// Removes an energy buffer. If attached, detaches first.
    pub fn remove_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.host.world_mut().remove_energy_buffer(id)
    }

    /// Attaches an energy buffer to a power node.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeId,
    ) -> Result<(), EnergyBufferError> {
        self.host.world_mut().attach_energy_buffer(id, node)
    }

    /// Detaches an energy buffer from its power node.
    ///
    /// The buffer retains a proportional share of the network's pool charge.
    pub fn detach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.host.world_mut().detach_energy_buffer(id)
    }

    /// Returns info about an energy buffer.
    pub fn energy_buffer_info(&self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        self.host.world().energy_buffer_info(id)
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(&self, id: EnergyBufferId) -> Option<CompactEnergy> {
        self.host.world().energy_buffer_charge(id)
    }

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    /// Creates a new passive consumer with the given drain rate.
    ///
    /// Starts unattached. Attach to a power node via [`attach_passive_consumer`].
    pub fn add_passive_consumer(&mut self, power: CompactPower) -> PassiveConsumerId {
        self.host.world_mut().add_passive_consumer(power)
    }

    /// Removes a passive consumer. If attached, detaches from its network first.
    pub fn remove_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.host.world_mut().remove_passive_consumer(id)
    }

    /// Attaches a passive consumer to a power node.
    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.host.world_mut().attach_passive_consumer(id, node)
    }

    /// Detaches a passive consumer from its power node.
    pub fn detach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.host.world_mut().detach_passive_consumer(id)
    }

    /// Updates the drain rate of a passive consumer.
    pub fn set_passive_consumer_power(
        &mut self,
        id: PassiveConsumerId,
        power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.host.world_mut().set_passive_consumer_power(id, power)
    }

    /// Returns info about a passive consumer.
    pub fn passive_consumer_info(&self, id: PassiveConsumerId) -> Option<PassiveConsumerInfo> {
        self.host.world().passive_consumer_info(id)
    }

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    /// Creates a new active power buffer.
    ///
    /// Starts empty and unattached. Attach to a power node to begin charging.
    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.host
            .world_mut()
            .add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    ///
    /// Also removes the buffer from the observation cache.
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        let result = self.host.world_mut().remove_active_power_buffer(id);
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
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.host.world_mut().attach_active_power_buffer(id, node)
    }

    /// Detaches an active power buffer from its power node.
    ///
    /// The buffer retains its current local charge.
    pub fn detach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.host.world_mut().detach_active_power_buffer(id)
    }

    /// Drains energy from an active power buffer.
    ///
    /// Returns `Ok(())` if the full amount was consumed. Re-syncs the
    /// observation cache so interpolation starts from the new charge level.
    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        let result = self.host.world_mut().drain_active_power_buffer(id, amount);
        if result.is_ok() {
            {
                let tick = self.host.world().current_tick();
                let world = self.host.world();
                self.client
                    .services
                    .sync_single_active_power_buffer(id, world, tick);
            }
        }
        result
    }

    /// Returns info about an active power buffer.
    pub fn active_power_buffer_info(
        &self,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        self.host.world().active_power_buffer_info(id)
    }

    /// Returns the current charge of an active power buffer.
    pub fn active_power_buffer_charge(&self, id: ActivePowerBufferId) -> Option<CompactEnergy> {
        self.host.world().active_power_buffer_charge(id)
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
        let tick = self.host.world().current_tick();
        self.client
            .services
            .sync_active_power_buffers(self.host.world(), tick);
    }

    /// Adds an active power buffer to the observation set.
    ///
    /// Immediately syncs the cache entry.
    pub fn observe_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.client.services.observe_active_power_buffer(id);
        self.client.services.sync_single_active_power_buffer(
            id,
            self.host.world(),
            self.host.world().current_tick(),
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

        // Collect satisfactions once for the entire batch
        let power_satisfactions = self.host.world_mut().collect_network_satisfactions();

        // Group factory IDs by segment to minimize segment locks
        let mut by_segment: HashMap<SegmentId, Vec<FactoryId>> = HashMap::new();
        for &factory_ref in factories {
            by_segment
                .entry(factory_ref.segment)
                .or_default()
                .push(factory_ref.local);
        }

        for (segment_id, factory_ids) in by_segment {
            if let Some(segment_arc) = self.host.world_mut().segment(segment_id) {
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

    /// Removes a segment from the world.
    ///
    /// Clears all render caches for the segment and unregisters factory power
    /// consumers from power networks.
    ///
    /// Returns `true` if the segment was removed, `false` if it didn't exist.
    pub fn remove_segment(&mut self, segment_id: SegmentId) -> bool {
        if !self.host.world_mut().remove_segment(segment_id) {
            return false;
        }
        self.client.services.remove_segment(segment_id);
        true
    }

    // === Drone Network Management ===

    /// Adds a drone network and returns its ID.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        self.host.world_mut().add_drone_network()
    }

    /// Registers a transport cost config and returns its ID.
    pub fn add_transport_cost_config(
        &mut self,
        config: factory_core::drone::TransportCostConfig,
    ) -> TransportCostConfigId {
        self.host.world_mut().add_transport_cost_config(config)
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
        self.host.world_mut().set_transport_cost_config(id, config)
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
            .world_mut()
            .set_drone_network_transport_cost_config(network_id, config_id)
    }

    /// Adds a drone network with a specific transport cost config.
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        self.host
            .world_mut()
            .add_drone_network_with_config(transport_cost_config_id)
    }

    /// Sets coordinates for a drone station.
    pub fn set_station_coords(&mut self, station: StationRef, coords: Coordinates) {
        self.host.world_mut().set_station_coords(station, coords);
    }

    /// Returns the coordinates of a station, if the segment and station exist.
    pub fn station_coords(&self, station: StationRef) -> Option<Coordinates> {
        self.host.world().station_coords(station)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.host.world().drone_network_count()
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
            .world_mut()
            .set_station_drone_count(station, mode, count)
    }

    /// Returns a full snapshot of station state, including config, energy,
    /// slot contents, and drone counts.
    pub fn station_info(&self, station: StationRef) -> Option<StationInfo> {
        self.host.world().station_info(station)
    }

    /// Returns the number of stations in a segment.
    pub fn station_count(&self, segment_id: SegmentId) -> Option<usize> {
        self.host.world().station_count(segment_id)
    }

    /// Returns the current energy level of a station's power buffer.
    pub fn station_energy_level(&self, station: StationRef) -> Option<CompactEnergy> {
        self.host.world().station_energy_level(station)
    }

    /// Returns `(available, in_flight, total)` drone counts for a station and transport mode.
    pub fn station_drone_counts(
        &self,
        station: StationRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        self.host.world().station_drone_counts(station, mode)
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
            .world_mut()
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
            .world_mut()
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
            .world_mut()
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
            .world_mut()
            .remove_station_drones(station, mode, count)
    }

    // === Private Implementation ===

    /// Syncs all observed factory cache entries from the segment.
    ///
    /// Ensures every observed factory has a cache entry populated with real
    /// segment data, not defaults. This is important for factories that never
    /// wake (e.g. no-recipe), which would otherwise never get synced.
    fn sync_single_factory(&mut self, segment_id: SegmentId, factory_id: FactoryId) {
        let Some(segment_arc) = self.host.world_mut().segment(segment_id) else {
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
        let Some(segment_arc) = self.host.world_mut().segment(segment_id) else {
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
        snapshot: WorldSnapshot,
        pending_mutations: Vec<MutationScheduled>,
    ) -> Vec<ClientOutput> {
        info!(
            "Received world snapshot at tick {} with {} segments",
            snapshot.current_tick,
            snapshot.segments.len()
        );

        // Replace local world with the snapshot state
        *self.host.world_mut() = World::from_snapshot(snapshot);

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

        // Clear and rebuild render caches for the new world state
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
        // Add segment to world
        if let Err(e) = self.host.world_mut().insert_segment(segment_id, segment) {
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
    ) -> Vec<ClientOutput> {
        if !matches!(self.client.state, ClientState::Running) {
            return vec![];
        }

        let mut outputs = self.view_mut().tick_local(&incoming_flights);

        // Emit MutationApplied outputs for each applied mutation (ID mapping confirmation)
        for applied in mutations_applied {
            outputs.push(ClientOutput::MutationApplied(Box::new(applied)));
        }

        // In networked mode, also send ack
        outputs.push(ClientOutput::SendTickAck {
            tick: self.current_tick(),
        });

        outputs
    }
}

impl Default for NetworkedClient {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientSubsystem {
    /// Compatibility shim: returns a `NetworkedClient` in `AwaitingWelcome` state.
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> NetworkedClient {
        NetworkedClient::new()
    }

    /// Compatibility shim: returns a `NetworkedClient` in `Running` state.
    pub fn new_offline() -> NetworkedClient {
        NetworkedClient::new_offline()
    }
}

/// Apply a list of `MutationOp`s to a `SegmentMutation`.
///
/// Shared logic between client and server for replaying mutation operations.
fn apply_ops_to_mutation(m: &mut SegmentMutation<'_>, ops: &[MutationOp]) {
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
    /// Mutates a segment and synchronizes render caches in a single step.
    pub fn mutate_segment<F>(
        &mut self,
        segment_id: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        let result = self.world.mutate_segment(segment_id, f);

        if let Some(Ok(ref commit)) = result {
            apply_commit_cache_effects_impl(
                self.world,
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
        apply_commit_cache_effects_impl(self.world, &mut self.client.services, segment_id, commit);
    }

    /// Runs one local simulation tick and syncs render caches.
    ///
    /// Used by `NetworkedClient::tick` / `process(ReceiveTick)`. Listen-host
    /// mode uses `post_tick_sync` instead (no local world run).
    pub fn tick_local(
        &mut self,
        // TODO(netcode): apply incoming drone flights to the local world
        // before running the tick. Intentionally unused today — the
        // networked handle_tick path already carries these but the apply
        // logic is not wired up yet. Not a Phase 2 regression.
        _incoming_flights: &[DroneFlightSchedule],
    ) -> Vec<ClientOutput> {
        apply_scheduled_mutations_impl(
            self.world,
            &mut self.client.services,
            &mut self.client.scheduled_mutations,
        );

        let world_run_span =
            tracing::info_span!("world_run", tick = self.world.current_tick()).entered();
        self.world.run();
        world_run_span.exit();

        self.post_tick_sync_impl();

        let tick = self.world.current_tick();
        vec![ClientOutput::TickCompleted { tick }]
    }

    /// Sync render caches against current world state without advancing the
    /// world. For listen-host mode where the server already ticked the world.
    pub fn post_tick_sync(&mut self) -> Vec<ClientOutput> {
        self.post_tick_sync_impl();
        let tick = self.world.current_tick();
        vec![ClientOutput::TickCompleted { tick }]
    }

    fn post_tick_sync_impl(&mut self) {
        let sync_span = tracing::info_span!("sync_entities").entered();
        for segment_id in self.world.segment_ids() {
            if let Some(segment_arc) = self.world.segment(segment_id) {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                self.client
                    .services
                    .sync_entities(&segment, segment.current_tick());
            }
        }
        self.client
            .services
            .sync_active_power_buffers(self.world, self.world.current_tick());
        sync_span.exit();
    }
}

/// Disjoint-field helper so callers inside `ClientView` methods can invoke
/// it without a coarse `&mut self` borrow.
fn apply_commit_cache_effects_impl(
    world: &mut World,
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
        && let Some(segment_arc) = world.segment(segment_id)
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
    world: &mut World,
    services: &mut ClientServices,
    scheduled: &mut BTreeMap<Ticks, Vec<MutationScheduled>>,
) {
    let apply_tick = world.current_tick() + 1;
    let mutations = match scheduled.remove(&apply_tick) {
        Some(m) => m,
        None => return,
    };

    for mutation in &mutations {
        let segment_id = mutation.segment_id;
        let result = world.mutate_segment(segment_id, |m| {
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
                apply_commit_cache_effects_impl(world, services, segment_id, &commit);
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

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
    use factory_core::production::FactoryArrays;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::StorageSpec;
    use factory_core::world::segment::Segment;

    /// Creates an empty segment for testing.
    fn empty_segment() -> Segment {
        Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        )
    }

    #[test]
    fn new_client_starts_in_awaiting_welcome() {
        let client = NetworkedClient::new();
        assert_eq!(client.state(), ClientState::AwaitingWelcome);
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn offline_client_starts_in_running() {
        let client = NetworkedClient::new_offline();
        assert_eq!(client.state(), ClientState::Running);
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn receive_welcome_transitions_to_loading() {
        let mut client = NetworkedClient::new();

        let outputs = client.process(ClientInput::ReceiveWelcome {
            assigned_segments: vec![SegmentId::new(0, 0), SegmentId::new(1, 0)],
            initial_tick: 0,
        });

        assert_eq!(
            client.state(),
            ClientState::LoadingSegments {
                loaded: 0,
                total: 2
            }
        );
        assert_eq!(outputs.len(), 1);
        assert!(matches!(
            outputs[0],
            ClientOutput::NeedSegment {
                segment_id: SegmentId { .. }
            }
        ));
    }

    #[test]
    fn receive_welcome_with_no_segments_transitions_to_running() {
        let mut client = NetworkedClient::new();

        let outputs = client.process(ClientInput::ReceiveWelcome {
            assigned_segments: vec![],
            initial_tick: 0,
        });

        assert_eq!(client.state(), ClientState::Running);
        assert_eq!(outputs.len(), 1);
        assert!(matches!(outputs[0], ClientOutput::Ready));
    }

    #[test]
    fn load_segment_updates_state() {
        let mut client = NetworkedClient::new();

        client.process(ClientInput::ReceiveWelcome {
            assigned_segments: vec![SegmentId::new(0, 0)],
            initial_tick: 0,
        });

        let outputs = client.process(ClientInput::LoadSegment {
            segment_id: SegmentId::new(0, 0),
            segment: Box::new(empty_segment()),
        });

        assert_eq!(client.state(), ClientState::Running);
        assert!(outputs.iter().any(|o| matches!(o, ClientOutput::Ready)));
        assert_eq!(client.world().segment_count(), 1);
    }

    #[test]
    fn receive_tick_produces_ack_and_completed() {
        let mut client = NetworkedClient::new_offline();
        client
            .insert_segment(SegmentId::new(0, 0), empty_segment())
            .unwrap();

        // Switch to networked-style tick handling
        let mut networked_client = NetworkedClient::new();
        networked_client.process(ClientInput::ReceiveWelcome {
            assigned_segments: vec![SegmentId::new(0, 0)],
            initial_tick: 0,
        });
        networked_client.process(ClientInput::LoadSegment {
            segment_id: SegmentId::new(0, 0),
            segment: Box::new(empty_segment()),
        });

        let outputs = networked_client.process(ClientInput::ReceiveTick {
            tick: 0,
            incoming_flights: vec![],
            mutations_applied: vec![],
        });

        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
        );
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::TickCompleted { .. }))
        );
    }

    #[test]
    fn offline_tick_only_produces_completed() {
        let mut client = NetworkedClient::new_offline();
        client
            .insert_segment(SegmentId::new(0, 0), empty_segment())
            .unwrap();

        let outputs = client.tick();

        // Should have TickCompleted but NOT SendTickAck (no server)
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::TickCompleted { .. }))
        );
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::SendTickAck { .. }))
        );
    }

    #[test]
    fn disconnected_input_changes_state() {
        let mut client = NetworkedClient::new();

        client.process(ClientInput::Disconnected);

        assert_eq!(client.state(), ClientState::Disconnected);
    }

    #[test]
    fn tick_does_nothing_before_running() {
        let mut client = NetworkedClient::new();

        // Still in AwaitingWelcome
        let outputs = client.tick();
        assert!(outputs.is_empty());
    }

    #[test]
    fn services_accessible() {
        let client = NetworkedClient::new_offline();
        assert_eq!(client.services().belt_cache_count(), 0);
        assert_eq!(client.services().factory_cache_count(), 0);
    }

    #[test]
    fn insert_segment_adds_to_world() {
        let mut client = NetworkedClient::new_offline();

        client
            .insert_segment(SegmentId::new(0, 0), empty_segment())
            .unwrap();

        assert_eq!(client.world().segment_count(), 1);
    }

    // =========================================================================
    // Power Mutation Cache Sync Tests
    // =========================================================================

    #[test]
    fn detach_from_power_syncs_cache_immediately() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Create power node with a generator
        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Create segment with a consumer factory on the power node
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 10, 1).with_power_consumer(power_node, 100))
            .build_with_world(client.world());
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);

        // Observe the factory and run one tick to populate network satisfactions
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        client.tick();

        // Verify factory has full power satisfaction in cache
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 1024);

        // Detach from power — should immediately sync cache
        client
            .detach_from_power(PoweredEntityId::Factory(factory_ref))
            .unwrap();

        // Without calling tick(), the cache should reflect no power (satisfaction = 0)
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 0);
    }

    #[test]
    fn attach_to_power_syncs_cache_immediately() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Create power node with a generator
        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Create segment with an unpowered consumer factory
        let mut fb = FactoryBuilder::source(1, 1, 1);
        fb.power_role = factory_types::PowerRole::consumer(100);
        let segment = SegmentBuilder::new().factory(fb).build();
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);

        // Observe the factory and run one tick to populate network satisfactions
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        client.tick();

        // Verify factory has 0 satisfaction (consumer, no network)
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 0);

        // Attach to power — should immediately sync cache
        client
            .attach_to_power_node(PoweredEntityId::Factory(factory_ref), power_node)
            .unwrap();

        // Without calling tick(), the cache should reflect the network's satisfaction
        // (1024 = full power, since generator produces more than the single consumer needs)
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 1024);
    }

    #[test]
    fn network_stats_consumption_reflects_attached_consumers() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Create power node with a generator
        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Verify initial stats: no consumption
        let stats = client.power_node_stats(power_node).unwrap();
        assert_eq!(stats.consumption, 0, "no consumers attached yet");

        // Add a consumer factory (unpowered initially)
        let mut fb = FactoryBuilder::source(1, 1, 1);
        fb.power_role = factory_types::PowerRole::consumer(100);
        let segment = SegmentBuilder::new().factory(fb).build();
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);

        // Attach consumer to power — stats should now show consumption
        client
            .attach_to_power_node(PoweredEntityId::Factory(factory_ref), power_node)
            .unwrap();

        let stats = client.power_node_stats(power_node).unwrap();
        assert_eq!(
            stats.consumption, 100,
            "consumption should reflect the attached consumer's power demand"
        );

        // Detach consumer — stats should return to 0
        client
            .detach_from_power(PoweredEntityId::Factory(factory_ref))
            .unwrap();

        let stats = client.power_node_stats(power_node).unwrap();
        assert_eq!(
            stats.consumption, 0,
            "consumption should be 0 after detaching the consumer"
        );
    }

    #[test]
    fn network_stats_consumption_via_add_segment() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Create power node with a generator
        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Add segment with a consumer factory attached to the power node
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 200))
            .build_with_world(client.world());
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        // Stats should show consumption from the factory added via add_segment
        let stats = client.power_node_stats(power_node).unwrap();
        assert_eq!(
            stats.consumption, 200,
            "consumption should reflect consumer added via add_segment"
        );
    }

    #[test]
    fn network_stats_consumption_transfers_on_merge() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Network A: generator + no consumers
        let node_a = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, node_a).unwrap();

        // Network B: consumer factory
        let node_b = client.add_power_node();
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(node_b, 300))
            .build_with_world(client.world());
        client
            .insert_segment(SegmentId::new(0, 0), segment)
            .unwrap();

        // Before merge: network A has 0 consumption, network B has 300
        let stats_a = client.power_node_stats(node_a).unwrap();
        assert_eq!(stats_a.consumption, 0);
        let stats_b = client.power_node_stats(node_b).unwrap();
        assert_eq!(stats_b.consumption, 300);

        // Connect networks — merge B into A
        client.connect_power_nodes(node_a, node_b).unwrap();

        // After merge: merged network should have 300 consumption
        let stats = client.power_node_stats(node_a).unwrap();
        assert_eq!(
            stats.consumption, 300,
            "consumption should transfer during network merge"
        );
    }

    #[test]
    fn connect_power_nodes_syncs_cache_immediately() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Network A: has a generator (powered)
        let node_a = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, node_a).unwrap();

        // Network B: no generator (unpowered)
        let node_b = client.add_power_node();

        // Create segment with a consumer factory on network B (no power)
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1).with_power_consumer(node_b, 100))
            .build_with_world(client.world());
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);

        // Observe and tick to populate cache with 0 satisfaction
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 0);

        // Connect networks — factory merges into powered network
        client.connect_power_nodes(node_a, node_b).unwrap();

        // Without calling tick(), cache should reflect full satisfaction
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 1024);
    }

    #[test]
    fn disconnect_power_nodes_syncs_cache_immediately() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Two connected nodes forming one network
        let node_a = client.add_power_node();
        let node_b = client.add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        // Generator only on node A's side
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, node_a).unwrap();

        // Factory as a consumer — no power_node_id yet (will attach to node B)
        let mut fb = FactoryBuilder::source(1, 1, 1);
        fb.power_role = factory_types::PowerRole::consumer(100);
        let segment = SegmentBuilder::new().factory(fb).build();
        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);

        // Attach factory to node B (on the merged powered network)
        client
            .attach_to_power_node(PoweredEntityId::Factory(factory_ref), node_b)
            .unwrap();

        // Observe and tick to populate cache with full satisfaction
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 1024);

        // Disconnect — splits network, factory on node_b side loses generator
        client.disconnect_power_nodes(node_a, node_b).unwrap();

        // Without calling tick(), cache should reflect 0 satisfaction
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 0);
    }

    // =========================================================================
    // Power Topology + Execution Cache Sync Tests
    // =========================================================================
    // These tests verify that the factory cache reports correct power satisfaction
    // after topology mutations with actively running (mid-cycle) factories.

    #[test]
    fn split_cache_reports_correct_satisfaction_after_execution() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Two connected nodes, generator only on A
        let node_a = client.add_power_node();
        let node_b = client.add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        let pg = client.add_passive_generator(200);
        client.attach_passive_generator(pg, node_a).unwrap();

        // Consumer factory on node_b
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_b, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);

        // Observe and run several ticks so factory is mid-cycle
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..5 {
            client.tick();
        }

        // Verify factory is running with full power
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(entry.power_satisfaction(), 1024);

        // Split — factory on node_b loses generator
        client.disconnect_power_nodes(node_a, node_b).unwrap();

        // Without calling tick(): cache should immediately show 0
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            0,
            "Cache should immediately reflect 0 satisfaction after split"
        );

        // After one more tick: still 0
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            0,
            "Cache should still show 0 after tick post-split"
        );
    }

    /// Merging a well-powered network into an underpowered one should
    /// immediately update the factory cache to reflect improved satisfaction.
    ///
    /// Note: `sync_network_merge` does not transfer passive generators from
    /// the absorbed network. The lower-ID network survives. We create the
    /// generator-rich node first so its network survives with its generators.
    #[test]
    fn merge_cache_reports_improved_satisfaction_after_execution() {
        use factory_core::power::POWER_SCALE;
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Create node_b FIRST so it gets the lower PowerNetworkId.
        // Its network will survive the merge, preserving its 100W generator.
        let node_b = client.add_power_node();
        let pg = client.add_passive_generator(100);
        client.attach_passive_generator(pg, node_b).unwrap();

        // Node A: weak generator (50W), consumer needs 100W → 50%
        let node_a = client.add_power_node();
        let pg = client.add_passive_generator(50);
        client.attach_passive_generator(pg, node_a).unwrap();

        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);

        // Observe and run — factory at 50% satisfaction
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..5 {
            client.tick();
        }

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            POWER_SCALE / 2,
            "Should be at 50% before merge"
        );

        // Merge: net_b (lower ID, 100W gen) absorbs net_a (higher ID, 50W gen lost).
        // Surviving network has 100W gen, 100W consumption → 100%.
        client.connect_power_nodes(node_a, node_b).unwrap();

        // Without calling tick(): cache should immediately reflect 100%
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            POWER_SCALE,
            "Cache should immediately reflect 100% after merge"
        );

        // After tick: still 100%
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            POWER_SCALE,
            "Cache should still show 100% after tick post-merge"
        );
    }

    // =========================================================================
    // Tick-Based Satisfaction Cache Sync Tests
    // =========================================================================
    // These tests verify that the factory cache updates within one tick when
    // power satisfaction changes via generator add/remove (NOT topology mutation).
    // This exercises the World::run() → satisfaction_changed_factories →
    // sync_entities() path, which is distinct from the immediate sync path
    // used by connect/disconnect_power_nodes.

    /// Adding a generator between ticks should update the factory cache
    /// on the very next tick (no stale data for more than 1 tick).
    #[test]
    fn cache_updates_within_one_tick_on_satisfaction_increase() {
        use factory_core::power::POWER_SCALE;
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        let power_node = client.add_power_node();

        // Start with 50% satisfaction
        let pg = client.add_passive_generator(50);
        client.attach_passive_generator(pg, power_node).unwrap();

        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 100).with_power_consumer(power_node, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);

        // Observe and run until factory is mid-cycle at 50%
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..5 {
            client.tick();
        }

        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_id).unwrap().power_satisfaction(),
            POWER_SCALE / 2,
            "Should be at 50% before generator add"
        );

        // Add generator → satisfaction should jump to 100%
        let pg = client.add_passive_generator(50);
        client.attach_passive_generator(pg, power_node).unwrap();

        // ONE tick should be enough to update the cache
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_id).unwrap().power_satisfaction(),
            POWER_SCALE,
            "Cache must reflect 100% satisfaction within one tick of generator add"
        );
    }

    /// Removing a generator between ticks should update the factory cache
    /// on the very next tick (no stale data for more than 1 tick).
    #[test]
    fn cache_updates_within_one_tick_on_satisfaction_decrease() {
        use factory_core::power::POWER_SCALE;
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        let power_node = client.add_power_node();

        // Start with 100% satisfaction (two 50W generators = 100W total)
        let pg = client.add_passive_generator(50);
        client.attach_passive_generator(pg, power_node).unwrap();
        let gen_to_remove = client.add_passive_generator(50);
        client
            .attach_passive_generator(gen_to_remove, power_node)
            .unwrap();

        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 100).with_power_consumer(power_node, 100))
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0);

        // Observe and run at 100%
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..5 {
            client.tick();
        }

        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_id).unwrap().power_satisfaction(),
            POWER_SCALE,
            "Should be at 100% before generator removal"
        );

        // Remove one 50W generator → satisfaction drops to 50%
        client.remove_passive_generator(gen_to_remove).unwrap();

        // ONE tick should be enough to update the cache
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_id).unwrap().power_satisfaction(),
            POWER_SCALE / 2,
            "Cache must reflect 50% satisfaction within one tick of generator removal"
        );
    }

    /// After a split, factory cache should report correct satisfaction for
    /// both sides: 100% for the side with the generator, 0% for the side
    /// without.
    ///
    /// Passive generators live on the PowerNetwork object. After a split,
    /// the original network (node_a's side) keeps its generators while the
    /// new network (node_b's side) starts with none.
    #[test]
    fn split_cache_reports_correct_satisfaction_both_sides() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Two nodes, connected into one network
        let node_a = client.add_power_node();
        let node_b = client.add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        // Generator on node_a (stays on node_a's side after split)
        let pg = client.add_passive_generator(200);
        client.attach_passive_generator(pg, node_a).unwrap();

        // Two consumers, one on each node
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
            .factory(FactoryBuilder::source(2, 1, 10).with_power_consumer(node_b, 100))
            .storage(1000, cfg)
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .connect_factory_to_storage(1, 1)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let factory_a = FactoryId::new(0);
        let factory_b = FactoryId::new(1);

        // Observe both and run
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_a, factory_b]);
        for _ in 0..5 {
            client.tick();
        }

        // Both at 100% (200W gen / 200W cons)
        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(cache.get(factory_a).unwrap().power_satisfaction(), 1024);
        assert_eq!(cache.get(factory_b).unwrap().power_satisfaction(), 1024);

        // Split — node_a keeps generator, node_b gets nothing
        client.disconnect_power_nodes(node_a, node_b).unwrap();

        // Cache should immediately reflect the correct satisfaction for each side
        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_a).unwrap().power_satisfaction(),
            1024,
            "Factory A should have 100% after split (has generator)"
        );
        assert_eq!(
            cache.get(factory_b).unwrap().power_satisfaction(),
            0,
            "Factory B should have 0% after split (lost generator)"
        );

        // After tick: same values
        client.tick();

        let cache = client.services().factory_cache(segment_id).unwrap();
        assert_eq!(
            cache.get(factory_a).unwrap().power_satisfaction(),
            1024,
            "Factory A still 100% after tick"
        );
        assert_eq!(
            cache.get(factory_b).unwrap().power_satisfaction(),
            0,
            "Factory B still 0% after tick"
        );
    }

    /// When a fuel generator's network is absorbed into a consumer's network,
    /// the consumer's cache should immediately reflect the improved satisfaction.
    ///
    /// This is the tricky case: the consumer's network (lower ID) survives but
    /// had 0% satisfaction. The merge transfers online_fuel_capacity, but
    /// `satisfaction()` is a cached value that hasn't been recalculated yet.
    /// The cache sync must see the updated satisfaction, not the stale value.
    #[test]
    fn fuel_generator_merge_cache_syncs_when_consumer_network_survives() {
        use factory_core::power::POWER_SCALE;
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Consumer's node created FIRST → lower PowerNetworkId → survives merge
        let consumer_node = client.add_power_node();
        // Generator's node created second → higher PowerNetworkId → absorbed
        let generator_node = client.add_power_node();

        // Segment: fuel storage → generator (on generator_node)
        //          consumer (on consumer_node) → output storage
        let segment = SegmentBuilder::new()
            .storage_with_items(cfg, 100, 50) // fuel
            .factory(
                FactoryBuilder::sink(vec![(100, 1)], 5).with_power_producer(generator_node, 500),
            )
            .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(consumer_node, 100))
            .storage(1000, cfg)
            .connect_storage_to_factory(0, 0, 0)
            .connect_factory_to_storage(1, 1)
            .build_with_world(client.world());

        let segment_id = SegmentId::new(0, 0);
        client.insert_segment(segment_id, segment).unwrap();

        let consumer_factory_id = FactoryId::new(1);

        // Observe and run — generator starts consuming fuel on its isolated network
        client
            .services_mut()
            .set_observed_factories(segment_id, &[consumer_factory_id]);
        for _ in 0..20 {
            client.tick();
        }

        // Consumer should have 0% (no generator on its network)
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(consumer_factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            0,
            "Consumer should have 0% before merge"
        );

        // Connect nodes — consumer's network survives, gains generator's fuel capacity
        client
            .connect_power_nodes(consumer_node, generator_node)
            .unwrap();

        // Without tick: cache should reflect improved satisfaction immediately
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(consumer_factory_id).unwrap();
        assert_eq!(
            entry.power_satisfaction(),
            POWER_SCALE,
            "Cache should immediately reflect 100% after fuel generator merge"
        );
    }

    // =========================================================================
    // Fluid Network Cache Tests
    // =========================================================================

    /// When a fluid consumer network merges with a producer network,
    /// the client cache should immediately reflect the improved satisfaction
    /// without requiring an intervening tick.
    #[test]
    fn fluid_merge_cache_syncs_when_consumer_network_survives() {
        use factory_core::fluid::FLUID_SCALE;
        use factory_core::utils::builders::FactoryBuilder;

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
        let segment_id = SegmentId::new(0, 0);

        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(10_000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Segment: source factory with fluid input on consumer_node → output storage
        let tpc = 10u16;
        let vpc = 100u16;
        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::source(1, 1, tpc)
                    .with_power_consumer(power_node, 100)
                    .with_fluid_input(1 /* WATER */, vpc, 500),
            )
            .storage(1000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_with_world(client.world());

        client.insert_segment(segment_id, segment).unwrap();

        // Consumer's node created FIRST → lower FluidNetworkId → survives merge
        let (consumer_node, _consumer_net) = client.add_fluid_node(segment_id).unwrap();
        client.add_tank(consumer_node, 100_000).unwrap();

        // Producer's node created second → higher FluidNetworkId → absorbed
        let (producer_node, _producer_net) = client.add_fluid_node(segment_id).unwrap();
        let src = client.add_passive_fluid_source(segment_id, 500).unwrap();
        client
            .attach_passive_fluid_source(segment_id, src, producer_node.local)
            .unwrap();
        client.add_tank(producer_node, 100_000).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);
        client
            .connect_fluid_input(factory_ref, 0, consumer_node)
            .unwrap();

        // Observe and run — factory is on consumer network (no source)
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..20 {
            client.tick();
        }

        // Consumer should have 0% fluid satisfaction (no source on its network)
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.fluid_satisfaction(),
            0,
            "Consumer should have 0% fluid satisfaction before merge"
        );

        // Connect nodes — consumer's network survives, gains producer's passive source + pool
        client
            .connect_fluid_nodes(consumer_node, producer_node)
            .unwrap();

        // Without tick: cache should reflect improved satisfaction immediately
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.fluid_satisfaction(),
            FLUID_SCALE,
            "Cache should immediately reflect 100% fluid satisfaction after merge"
        );
    }

    /// A mixed-input factory observable via client cache should not show
    /// production when fluid is unavailable.
    #[test]
    fn mixed_input_factory_no_progress_without_fluid_client() {
        use factory_core::utils::builders::FactoryBuilder;

        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
        let segment_id = SegmentId::new(0, 0);

        let power_node = client.add_power_node();
        let pg = client.add_passive_generator(10_000);
        client.attach_passive_generator(pg, power_node).unwrap();

        // Segment: item storage → processor (needs items + fluid) → output storage
        let tpc = 5u16;
        let vpc = 50u16;
        let segment = SegmentBuilder::new()
            .storage_with_items(cfg, 100, 50) // item input
            .factory(
                FactoryBuilder::processor(vec![(100, 1)], vec![(200, 1)], tpc)
                    .with_power_consumer(power_node, 100)
                    .with_fluid_input(1 /* WATER */, vpc, 500),
            )
            .storage(1000, cfg)
            .connect_storage_to_factory(0, 0, 0)
            .connect_factory_to_storage(0, 1)
            .build_with_world(client.world());

        client.insert_segment(segment_id, segment).unwrap();

        // Fluid network with tank but NO source and NO pool
        let (fluid_node, _fluid_net) = client.add_fluid_node(segment_id).unwrap();
        client.add_tank(fluid_node, 10_000).unwrap();

        let factory_id = FactoryId::new(0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);
        client
            .connect_fluid_input(factory_ref, 0, fluid_node)
            .unwrap();

        // Observe and run
        client
            .services_mut()
            .set_observed_factories(segment_id, &[factory_id]);
        for _ in 0..100 {
            client.tick();
        }

        // Factory should have 0% fluid satisfaction
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(factory_id).unwrap();
        assert_eq!(
            entry.fluid_satisfaction(),
            0,
            "Factory should have 0% fluid satisfaction with no source"
        );

        // Output storage should be empty — factory shouldn't have produced
        let seg = client.world().segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let output_items = seg.storages()[1].total_item_count();
        assert_eq!(
            output_items, 0,
            "Factory with items but NO fluid should not produce, got {output_items}"
        );
    }

    // =========================================================================
    // Active Power Buffer Cache Tests
    // =========================================================================

    #[test]
    fn observe_active_buffer_populates_cache() {
        let mut client = NetworkedClient::new_offline();

        let node = client.add_power_node();
        let pg = client.add_passive_generator(1000);
        client.attach_passive_generator(pg, node).unwrap();

        let buf = client.add_active_power_buffer(10240, 100);
        client.attach_active_power_buffer(buf, node).unwrap();

        // Observe — should immediately sync
        client.observe_active_power_buffer(buf);

        let cache = client.active_power_buffer_cache();
        let entry = cache.get(buf).unwrap();
        assert_eq!(entry.capacity(), 10240);
        // Before any tick runs, charge is 0
        assert_eq!(entry.charge(RenderTick::at_tick(0)) as u64, 0);
    }

    #[test]
    fn active_buffer_cache_syncs_on_tick() {
        let mut client = NetworkedClient::new_offline();

        let node = client.add_power_node();
        let pg = client.add_passive_generator(10000);
        client.attach_passive_generator(pg, node).unwrap();

        let buf = client.add_active_power_buffer(10240, 100);
        client.attach_active_power_buffer(buf, node).unwrap();
        client.observe_active_power_buffer(buf);

        // Run one tick — buffer charges
        client.tick();

        let cache = client.active_power_buffer_cache();
        let entry = cache.get(buf).unwrap();
        let charge = entry.charge(RenderTick::at_tick(client.current_tick()));
        assert!(charge > 0.0, "Buffer should have charged after one tick");
    }

    #[test]
    fn active_buffer_cache_interpolates_between_ticks() {
        let mut client = NetworkedClient::new_offline();

        let node = client.add_power_node();
        let pg = client.add_passive_generator(10000);
        client.attach_passive_generator(pg, node).unwrap();

        let buf = client.add_active_power_buffer(10240, 100);
        client.attach_active_power_buffer(buf, node).unwrap();
        client.observe_active_power_buffer(buf);

        client.tick();

        let tick = client.current_tick();
        let cache = client.active_power_buffer_cache();
        let entry = cache.get(buf).unwrap();

        let at_tick = entry.charge(RenderTick::at_tick(tick));
        let mid_tick = entry.charge(RenderTick::new(tick, 0.5));

        // Mid-tick should be higher than at-tick (buffer is charging)
        assert!(
            mid_tick > at_tick,
            "Interpolated charge at mid-tick ({mid_tick}) should exceed charge at tick ({at_tick})"
        );
    }

    #[test]
    fn drain_resyncs_active_buffer_cache() {
        let mut client = NetworkedClient::new_offline();

        let node = client.add_power_node();
        let pg = client.add_passive_generator(10000);
        client.attach_passive_generator(pg, node).unwrap();

        let buf = client.add_active_power_buffer(10240, 100);
        client.attach_active_power_buffer(buf, node).unwrap();
        client.observe_active_power_buffer(buf);

        // Run several ticks to accumulate charge
        for _ in 0..20 {
            client.tick();
        }

        let tick = client.current_tick();
        let charge_before = client
            .active_power_buffer_cache()
            .get(buf)
            .unwrap()
            .charge(RenderTick::at_tick(tick));
        assert!(
            charge_before > 500.0,
            "Should have accumulated significant charge"
        );

        // Drain some energy
        client.drain_active_power_buffer(buf, 500).unwrap();

        // Cache should immediately reflect the lower charge
        let charge_after = client
            .active_power_buffer_cache()
            .get(buf)
            .unwrap()
            .charge(RenderTick::at_tick(tick));
        assert!(
            charge_after < charge_before - 400.0,
            "Cache charge ({charge_after}) should be ~500 less than before ({charge_before})"
        );
    }

    #[test]
    fn remove_active_buffer_cleans_up_cache() {
        let mut client = NetworkedClient::new_offline();

        let buf = client.add_active_power_buffer(10240, 100);
        client.observe_active_power_buffer(buf);

        assert!(client.active_power_buffer_cache().get(buf).is_some());

        client.remove_active_power_buffer(buf).unwrap();

        assert!(client.active_power_buffer_cache().get(buf).is_none());
        assert!(!client.active_power_buffer_cache().is_observed(buf));
    }

    #[test]
    fn unobserved_buffer_not_in_cache() {
        let mut client = NetworkedClient::new_offline();

        let node = client.add_power_node();
        let pg = client.add_passive_generator(10000);
        client.attach_passive_generator(pg, node).unwrap();

        let buf = client.add_active_power_buffer(10240, 100);
        client.attach_active_power_buffer(buf, node).unwrap();

        // Don't observe — run ticks
        client.tick();
        client.tick();

        // Cache should have no entry for this buffer
        assert!(client.active_power_buffer_cache().get(buf).is_none());
    }

    #[test]
    fn set_observed_replaces_observation_set() {
        let mut client = NetworkedClient::new_offline();

        let buf_a = client.add_active_power_buffer(1000, 10);
        let buf_b = client.add_active_power_buffer(2000, 20);

        client.set_observed_active_power_buffers(&[buf_a, buf_b]);
        assert!(client.active_power_buffer_cache().is_observed(buf_a));
        assert!(client.active_power_buffer_cache().is_observed(buf_b));

        // Replace with only buf_b
        client.set_observed_active_power_buffers(&[buf_b]);
        assert!(!client.active_power_buffer_cache().is_observed(buf_a));
        assert!(client.active_power_buffer_cache().is_observed(buf_b));
    }

    // =========================================================================
    // Mutation Request Tests
    // =========================================================================

    fn setup_networked_client() -> (NetworkedClient, SegmentId) {
        let mut client = NetworkedClient::new();
        let segment_id = SegmentId::new(0, 0);

        client.process(ClientInput::ReceiveWelcome {
            assigned_segments: vec![segment_id],
            initial_tick: 0,
        });
        client.process(ClientInput::LoadSegment {
            segment_id,
            segment: Box::new(empty_segment()),
        });

        (client, segment_id)
    }

    #[test]
    fn request_mutation_emits_send_request() {
        let (mut client, segment_id) = setup_networked_client();

        let (request_id, outputs) = client.request_mutation(
            segment_id,
            vec![MutationOp::AddStorage {
                spec: StorageSpec::new(500, SlotLimitConfigId::NONE),
            }],
            vec![None],
        );

        assert_eq!(request_id, 0);
        assert_eq!(outputs.len(), 1);
        assert!(matches!(
            &outputs[0],
            ClientOutput::SendMutationRequest(req) if req.request_id == 0
        ));
        assert_eq!(client.pending_mutation_count(), 1);
    }

    #[test]
    fn request_mutation_increments_ids() {
        let (mut client, segment_id) = setup_networked_client();

        let (id1, _) = client.request_mutation(segment_id, vec![], vec![]);
        let (id2, _) = client.request_mutation(segment_id, vec![], vec![]);
        let (id3, _) = client.request_mutation(segment_id, vec![], vec![]);

        assert_eq!(id1, 0);
        assert_eq!(id2, 1);
        assert_eq!(id3, 2);
        assert_eq!(client.pending_mutation_count(), 3);
    }

    #[test]
    fn mutation_scheduled_emits_accepted_for_own_request() {
        let (mut client, segment_id) = setup_networked_client();

        let (request_id, _) = client.request_mutation(segment_id, vec![], vec![]);

        let outputs = client.process(ClientInput::ReceiveMutationScheduled(MutationScheduled {
            request_id,
            segment_id,
            operations: vec![],
            operation_metadata: vec![],
            accepted_at_tick: 0,
            apply_at_tick: 2,
            commit_mode: CommitMode::Atomic,
        }));

        assert!(outputs.iter().any(|o| matches!(
            o,
            ClientOutput::MutationAccepted {
                request_id: rid,
                apply_at_tick: 2,
            } if *rid == request_id
        )));
        assert_eq!(client.pending_mutation_count(), 0);
        assert_eq!(client.scheduled_mutation_count(), 1);
    }

    #[test]
    fn mutation_scheduled_no_output_for_others_request() {
        let (mut client, segment_id) = setup_networked_client();

        // Receive a scheduled mutation we didn't request (from another client)
        let outputs = client.process(ClientInput::ReceiveMutationScheduled(MutationScheduled {
            request_id: 999,
            segment_id,
            operations: vec![],
            operation_metadata: vec![],
            accepted_at_tick: 0,
            apply_at_tick: 2,
            commit_mode: CommitMode::Atomic,
        }));

        // No MutationAccepted output since this isn't our request
        assert!(outputs.is_empty());
        // But still queued for application
        assert_eq!(client.scheduled_mutation_count(), 1);
    }

    #[test]
    fn mutation_rejected_emits_rejected_output() {
        let (mut client, segment_id) = setup_networked_client();

        let (request_id, _) = client.request_mutation(segment_id, vec![], vec![]);

        let outputs = client.process(ClientInput::ReceiveMutationRejected(MutationRejected {
            request_id,
            error: MutationErrorKind::SegmentNotAssigned,
        }));

        assert!(outputs.iter().any(|o| matches!(
            o,
            ClientOutput::MutationRejected { request_id: rid, .. } if *rid == request_id
        )));
        assert_eq!(client.pending_mutation_count(), 0);
    }

    #[test]
    fn mutation_rejected_for_unknown_request_ignored() {
        let (mut client, _segment_id) = setup_networked_client();

        let outputs = client.process(ClientInput::ReceiveMutationRejected(MutationRejected {
            request_id: 999,
            error: MutationErrorKind::SegmentNotAssigned,
        }));

        assert!(outputs.is_empty());
    }

    #[test]
    fn scheduled_mutation_applied_at_correct_tick() {
        let mut client = NetworkedClient::new_offline();
        let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
        let segment = SegmentBuilder::new()
            .storage(100, cfg)
            .build_with_world(client.world());
        let segment_id = client.add_segment(segment).unwrap();

        assert_eq!(client.storage_count(segment_id), Some(1));

        // Manually queue a mutation for apply_at_tick = 2
        client
            .sidecar_mut()
            .scheduled_mutations
            .entry(2)
            .or_default()
            .push(MutationScheduled {
                request_id: 0,
                segment_id,
                operations: vec![MutationOp::AddStorage {
                    spec: StorageSpec::new(500, cfg),
                }],
                operation_metadata: vec![None],
                accepted_at_tick: 0,
                apply_at_tick: 2,
                commit_mode: CommitMode::Atomic,
            });

        // Tick 1: mutation should NOT be applied yet (apply_at_tick = 2)
        client.tick();
        assert_eq!(client.storage_count(segment_id), Some(1));

        // Tick 2: mutation should be applied
        client.tick();
        assert_eq!(client.storage_count(segment_id), Some(2));
    }

    #[test]
    fn mutations_applied_output_forwarded_from_server() {
        let (mut client, segment_id) = setup_networked_client();

        let applied = AppliedMutation {
            request_id: 42,
            segment_id,
            operations: vec![],
            operation_metadata: vec![],
            id_mappings: factory_protocol::mutation::IdMappings::default(),
            item_loss: factory_core::world::ItemLossReport::default(),
            operation_failures: vec![],
        };

        let outputs = client.process(ClientInput::ReceiveTick {
            tick: 0,
            incoming_flights: vec![],
            mutations_applied: vec![applied],
        });

        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, ClientOutput::MutationApplied(a) if a.request_id == 42))
        );
    }
}
