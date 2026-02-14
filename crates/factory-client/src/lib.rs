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
//!         ClientOutput::TickCompleted { entities_to_sync, .. } => update_game(entities_to_sync),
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
//! client.add_segment(segment_id, segment);
//! client.add_power_network(network_id, network);
//!
//! // Game loop
//! loop {
//!     let outputs = client.tick();
//!     for output in outputs {
//!         if let ClientOutput::TickCompleted { entities_to_sync, .. } = output {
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

mod belt_cache;
mod entity_cache;
mod factory_cache;
mod render_tick;
mod services;

pub use belt_cache::{BeltCacheEntry, LocalBeltCache};
pub use entity_cache::EntityCache;
pub use factory_cache::FactoryCacheEntry;
pub use render_tick::RenderTick;
pub use services::ClientServices;

// Re-export types from factory-core for convenience
pub use factory_core::logistics::buffer::ConnectionBufferId;
pub use factory_core::logistics::{MultiStack, ObservedStorageState, RouterInfo, Stack};
pub use factory_core::power::{
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNodeError,
};
pub use factory_core::production::FactoryBufferInfo;
pub use factory_core::world::AddSegmentError;
pub use factory_core::world::mutation::{CommitResult, MutationError, SegmentMutation};
pub use factory_core::world::segment::EntitiesToSync;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_protocol::DroneFlightSchedule;
use factory_types::{
    FactoryId, FactoryRef, ItemType, PowerNetworkId, PowerNodeId, PoweredEntityId, RouterRef,
    SegmentId, StorageRef, Ticks,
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
    /// Tick completed locally.
    TickCompleted {
        tick: Ticks,
        entities_to_sync: HashMap<SegmentId, EntitiesToSync>,
    },
}

/// Synchronous client simulation state machine.
///
/// This runs local simulation of assigned segments and syncs with the server
/// using lockstep tick synchronization. It is transport-agnostic.
pub struct ClientSubsystem {
    /// The simulation world (owns segments, power networks, drone networks).
    world: World,
    /// Rendering and observation services.
    services: ClientServices,
    /// Current state.
    state: ClientState,
    /// Segments pending load (networked mode only).
    pending_segments: Vec<SegmentId>,
}

impl ClientSubsystem {
    /// Creates a new client subsystem in networked mode.
    ///
    /// Starts in `AwaitingWelcome` state. Use `process()` to handle server messages.
    pub fn new() -> Self {
        Self {
            world: World::new(),
            services: ClientServices::new(),
            state: ClientState::AwaitingWelcome,
            pending_segments: Vec::new(),
        }
    }

    /// Creates a new client subsystem in offline/self-hosted mode.
    ///
    /// Starts in `Running` state. Use `add_segment()`, `add_power_network()`,
    /// and `tick()` directly without network involvement.
    pub fn new_offline() -> Self {
        Self {
            world: World::new(),
            services: ClientServices::new(),
            state: ClientState::Running,
            pending_segments: Vec::new(),
        }
    }

    /// Returns the current state.
    pub fn state(&self) -> ClientState {
        self.state.clone()
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.world.current_tick()
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    ///
    /// For segment mutations, prefer [`mutate_segment()`](Self::mutate_segment)
    /// which automatically prunes caches for removed entities.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns a reference to the client services.
    pub fn services(&self) -> &ClientServices {
        &self.services
    }

    /// Returns a mutable reference to the client services.
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.services
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: ClientInput) -> Vec<ClientOutput> {
        match input {
            ClientInput::ReceiveWelcome {
                assigned_segments,
                initial_tick: _,
            } => self.handle_welcome(assigned_segments),
            ClientInput::LoadSegment {
                segment_id,
                segment,
            } => self.handle_load_segment(segment_id, *segment),
            ClientInput::ReceiveTick {
                tick,
                incoming_flights,
            } => self.handle_tick(tick, incoming_flights),
            ClientInput::Disconnected => {
                self.state = ClientState::Disconnected;
                vec![]
            }
        }
    }

    /// Runs a tick locally without server input (offline/self-hosted mode).
    ///
    /// Only works when state is `Running`. Returns `TickCompleted` output.
    /// Does not produce `SendTickAck` since there is no server.
    pub fn tick(&mut self) -> Vec<ClientOutput> {
        if !matches!(self.state, ClientState::Running) {
            return vec![];
        }

        self.execute_tick(&[])
    }

    // === Direct Segment/Network Management (Offline Mode) ===

    /// Directly adds a segment to the client's world.
    ///
    /// Use this in offline mode for setup. In networked mode, use the
    /// `ReceiveWelcome` + `LoadSegment` protocol instead.
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) -> Result<(), AddSegmentError> {
        self.world.insert_segment(id, segment)
    }

    /// Directly adds a power network to the client's world.
    ///
    /// Use this in offline mode for setup.
    pub fn add_power_network(&mut self, id: PowerNetworkId, network: PowerNetwork) {
        self.world
            .insert_power_network(id, network)
            .expect("duplicate power network ID");
    }

    /// Mutates a segment and automatically prunes caches for removed entities.
    ///
    /// This is the preferred way to mutate segments from game code. It wraps
    /// [`World::mutate_segment()`] and handles:
    /// - Removing belt cache entries for removed belts (including cascade)
    /// - Unobserving removed factories from the factory cache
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
        let result = self.world.mutate_segment(segment_id, f);

        if let Some(Ok(ref commit)) = result {
            if !commit.removed_belts.is_empty()
                && let Some(cache) = self.services.belt_cache_mut(segment_id)
            {
                for &belt_id in &commit.removed_belts {
                    cache.remove(belt_id);
                }
            }
            if !commit.removed_factories.is_empty()
                && let Some(cache) = self.services.factory_cache_mut(segment_id)
            {
                for &factory_id in &commit.removed_factories {
                    cache.unobserve(factory_id);
                }
                cache.cleanup_stale();
            }
        }

        result
    }

    /// Returns an Arc to a local segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.world.segment(id)
    }

    // === Entity Query Methods ===

    /// Returns connection topology info for a router.
    ///
    /// Delegates to `World::router_info`. No caching needed — router topology
    /// changes infrequently and the query is cheap.
    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        self.world.router_info(router)
    }

    // === Storage Access ===

    /// Returns full storage state including raw slot contents.
    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        self.world.storage_info(storage)
    }

    /// Returns the total item count in a storage.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.world.storage_item_count(storage)
    }

    /// Returns the item count for a specific type in a storage.
    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        self.world.storage_item_count_by_type(storage, item_type)
    }

    /// Places a stack at a specific slot in a storage (merge or swap).
    pub fn storage_set_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
        stack: Stack,
    ) -> Option<Option<Stack>> {
        self.world.storage_set_slot(storage, index, stack)
    }

    /// Removes and returns the stack at a specific slot in a storage.
    pub fn storage_take_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
    ) -> Option<Option<Stack>> {
        self.world.storage_take_slot(storage, index)
    }

    /// Moves a stack from one slot to another within a storage.
    pub fn storage_move_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Option<Option<Stack>> {
        self.world.storage_move_stack(storage, from, to)
    }

    /// Splits items from one slot into another within a storage.
    pub fn storage_split_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        count: u16,
        to: usize,
    ) -> Option<Option<Stack>> {
        self.world.storage_split_stack(storage, from, count, to)
    }

    /// Pushes multiple stacks into a storage. Returns any stacks that could not fit.
    pub fn storage_push_stacks(
        &mut self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Option<Vec<Stack>> {
        self.world.storage_push_stacks(storage, stacks)
    }

    /// Pulls items from a storage as stacks.
    pub fn storage_pull(
        &mut self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Option<Vec<MultiStack>> {
        self.world.storage_pull(storage, max_stacks, stack_size)
    }

    // === Factory Buffer Access ===

    /// Returns per-buffer information for a factory's input and output connections.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        self.world.factory_buffer_info(factory)
    }

    /// Pushes a stack into a factory's connection buffer. Respects the buffer's item filter.
    /// Returns the number of items that could not fit (0 = fully accepted).
    pub fn factory_buffer_push(
        &mut self,
        factory: FactoryRef,
        buffer: ConnectionBufferId,
        stack: Stack,
    ) -> Option<u16> {
        self.world.factory_buffer_push(factory, buffer, stack)
    }

    /// Pulls items from a factory's connection buffer.
    /// Returns the pulled Stack, or inner None if the buffer is empty.
    pub fn factory_buffer_pull(
        &mut self,
        factory: FactoryRef,
        buffer: ConnectionBufferId,
        count: u16,
    ) -> Option<Option<Stack>> {
        self.world.factory_buffer_pull(factory, buffer, count)
    }

    // === Power Mutation Methods ===

    /// Attach a powered entity to a power node, syncing the factory cache immediately.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        let result = self.world.attach_to_power_node(entity, node)?;
        if let PoweredEntityId::Factory(factory_ref) = entity {
            self.sync_factory_cache_for_ref(factory_ref);
        }
        Ok(result)
    }

    /// Detach entity from power, syncing the factory cache immediately.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        let result = self.world.detach_from_power(entity)?;
        if let PoweredEntityId::Factory(factory_ref) = entity {
            self.sync_factory_cache_for_ref(factory_ref);
        }
        Ok(result)
    }

    /// Connect two power nodes (may merge networks), syncing affected factory caches.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let result = self.world.connect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
    }

    /// Disconnect two power nodes (may split networks), syncing affected factory caches.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let result = self.world.disconnect_power_nodes(a, b)?;
        self.sync_factory_caches_batch(&result.affected_factories);
        Ok(result)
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
        let satisfactions = self.world.collect_network_satisfactions();

        // Group factory IDs by segment to minimize segment locks
        let mut by_segment: HashMap<SegmentId, Vec<FactoryId>> = HashMap::new();
        for &factory_ref in factories {
            by_segment
                .entry(factory_ref.segment)
                .or_default()
                .push(factory_ref.local);
        }

        for (segment_id, factory_ids) in by_segment {
            if let Some(segment_arc) = self.world.segment(segment_id) {
                let mut segment = segment_arc.lock().unwrap();
                segment.set_network_satisfactions(&satisfactions);
                for &factory_id in &factory_ids {
                    self.services.sync_factory(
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
        self.services.belt_cache(segment)
    }

    /// Returns a mutable reference to the belt cache for a segment.
    pub fn belt_cache_mut(&mut self, segment: SegmentId) -> Option<&mut LocalBeltCache> {
        self.services.belt_cache_mut(segment)
    }

    /// Returns a reference to the factory cache for a segment.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        self.services.factory_cache(segment)
    }

    /// Returns a mutable reference to the factory cache for a segment.
    pub fn factory_cache_mut(
        &mut self,
        segment: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryCacheEntry>> {
        self.services.factory_cache_mut(segment)
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Immediately syncs cache entries for all observed factories from the segment,
    /// so that factories which never wake (e.g. no-recipe) have correct state.
    pub fn set_observed_factories(&mut self, segment: SegmentId, ids: &[FactoryId]) {
        self.services.set_observed_factories(segment, ids);
        self.sync_observed_factories(segment);
    }

    /// Adds a factory to the observation set.
    ///
    /// Immediately syncs the cache entry from the segment so the factory has
    /// correct state even if it never wakes (e.g. no-recipe).
    pub fn observe_factory(&mut self, segment: SegmentId, id: FactoryId) {
        self.services.observe_factory(segment, id);
        self.sync_observed_factories(segment);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment: SegmentId, id: FactoryId) {
        self.services.unobserve_factory(segment, id);
    }

    /// Returns observed factory IDs for a segment.
    pub fn observed_factories(&self, segment: SegmentId) -> Option<&[FactoryId]> {
        self.services.observed_factories(segment)
    }

    /// Cleans up stale entries from the factory cache.
    pub fn cleanup_factory_cache(&mut self, segment: SegmentId) {
        self.services.cleanup_factory_cache(segment);
    }

    // === Private Implementation ===

    /// Syncs all observed factory cache entries from the segment.
    ///
    /// Ensures every observed factory has a cache entry populated with real
    /// segment data, not defaults. This is important for factories that never
    /// wake (e.g. no-recipe), which would otherwise never get synced.
    fn sync_observed_factories(&mut self, segment_id: SegmentId) {
        let Some(segment_arc) = self.world.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().unwrap();
        let tick = segment.current_tick();

        if let Some(cache) = self.services.factory_cache_mut(segment_id) {
            let observed: Vec<FactoryId> = cache.observed().to_vec();
            for id in observed {
                let entry = cache.get_or_create(id);
                entry.sync(id, &segment, tick);
            }
        }
    }

    fn handle_welcome(&mut self, assigned_segments: Vec<SegmentId>) -> Vec<ClientOutput> {
        self.pending_segments = assigned_segments;
        self.state = ClientState::LoadingSegments {
            loaded: 0,
            total: self.pending_segments.len(),
        };

        info!(
            "Received welcome with {} segments",
            self.pending_segments.len()
        );

        // Request first segment (or go directly to Ready if none)
        if let Some(&segment_id) = self.pending_segments.first() {
            vec![ClientOutput::NeedSegment { segment_id }]
        } else {
            self.state = ClientState::Running;
            vec![ClientOutput::Ready]
        }
    }

    fn handle_load_segment(
        &mut self,
        segment_id: SegmentId,
        segment: Segment,
    ) -> Vec<ClientOutput> {
        // Add segment to world
        if let Err(e) = self.world.insert_segment(segment_id, segment) {
            tracing::error!("Failed to load segment {:?}: {:?}", segment_id, e);
            return vec![];
        }

        // Remove from pending
        self.pending_segments.retain(|&id| id != segment_id);

        // Update state
        if let ClientState::LoadingSegments { loaded, total } = &mut self.state {
            *loaded += 1;
            info!("Loaded segment {:?} ({}/{})", segment_id, *loaded, *total);
        }

        // Request next or transition to Running
        if let Some(&next_segment) = self.pending_segments.first() {
            vec![ClientOutput::NeedSegment {
                segment_id: next_segment,
            }]
        } else {
            self.state = ClientState::Running;
            vec![ClientOutput::Ready]
        }
    }

    fn handle_tick(
        &mut self,
        _tick: Ticks,
        incoming_flights: Vec<DroneFlightSchedule>,
    ) -> Vec<ClientOutput> {
        if !matches!(self.state, ClientState::Running) {
            return vec![];
        }

        let mut outputs = self.execute_tick(&incoming_flights);

        // In networked mode, also send ack
        outputs.push(ClientOutput::SendTickAck {
            tick: self.current_tick(),
        });

        outputs
    }

    fn execute_tick(&mut self, incoming_flights: &[DroneFlightSchedule]) -> Vec<ClientOutput> {
        // TODO: Apply incoming drone flights to local segments
        let _ = incoming_flights;

        // Run the full world simulation
        let world_run_span =
            tracing::info_span!("world_run", tick = self.world.current_tick()).entered();
        let all_entities_to_sync = self.world.run();
        world_run_span.exit();

        // Sync entities to caches for rendering
        // Includes executed entities and factories with satisfaction changes
        let sync_span = tracing::info_span!("sync_entities").entered();
        for (segment_id, entities) in &all_entities_to_sync {
            if let Some(segment_arc) = self.world.segment(*segment_id) {
                let segment = segment_arc.lock().unwrap();
                self.services
                    .sync_entities(entities, &segment, segment.current_tick());
            }
        }
        sync_span.exit();

        let tick = self.current_tick();
        vec![ClientOutput::TickCompleted {
            tick,
            entities_to_sync: all_entities_to_sync,
        }]
    }
}

impl Default for ClientSubsystem {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
    use factory_core::production::FactoryArrays;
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
        let client = ClientSubsystem::new();
        assert_eq!(client.state(), ClientState::AwaitingWelcome);
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn offline_client_starts_in_running() {
        let client = ClientSubsystem::new_offline();
        assert_eq!(client.state(), ClientState::Running);
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn receive_welcome_transitions_to_loading() {
        let mut client = ClientSubsystem::new();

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
        let mut client = ClientSubsystem::new();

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
        let mut client = ClientSubsystem::new();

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
        let mut client = ClientSubsystem::new_offline();
        client
            .add_segment(SegmentId::new(0, 0), empty_segment())
            .unwrap();

        // Switch to networked-style tick handling
        let mut networked_client = ClientSubsystem::new();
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
        let mut client = ClientSubsystem::new_offline();
        client
            .add_segment(SegmentId::new(0, 0), empty_segment())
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
        let mut client = ClientSubsystem::new();

        client.process(ClientInput::Disconnected);

        assert_eq!(client.state(), ClientState::Disconnected);
    }

    #[test]
    fn tick_does_nothing_before_running() {
        let mut client = ClientSubsystem::new();

        // Still in AwaitingWelcome
        let outputs = client.tick();
        assert!(outputs.is_empty());
    }

    #[test]
    fn services_accessible() {
        let client = ClientSubsystem::new_offline();
        assert_eq!(client.services().belt_cache_count(), 0);
        assert_eq!(client.services().factory_cache_count(), 0);
    }

    #[test]
    fn world_mutable_access() {
        let mut client = ClientSubsystem::new_offline();

        client
            .world_mut()
            .insert_segment(SegmentId::new(0, 0), empty_segment())
            .unwrap();

        assert_eq!(client.world().segment_count(), 1);
    }

    // =========================================================================
    // Power Mutation Cache Sync Tests
    // =========================================================================

    #[test]
    fn detach_from_power_syncs_cache_immediately() {
        use factory_core::utils::{factories_only_segment, powered_source_factory};

        let mut client = ClientSubsystem::new_offline();

        // Create power node with a generator
        let power_node = client.world_mut().add_power_node();
        let network_id = client.world_mut().network_for_node(power_node).unwrap();
        client
            .world_mut()
            .add_constant_generator(network_id, 1000)
            .unwrap();

        // Create segment with a consumer factory on the network
        let mut factory_arrays = FactoryArrays::new();
        powered_source_factory(&mut factory_arrays, 1, 10, 1, 100, network_id);

        let segment = factories_only_segment(factory_arrays);
        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);
        let factory_ref = FactoryRef::new(segment_id, factory_id);

        // Attach factory to the power node
        client
            .attach_to_power_node(PoweredEntityId::Factory(factory_ref), power_node)
            .unwrap();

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
        use factory_core::production::factory::{FactoryConfig, Recipe};
        use factory_core::utils::factories_only_segment;

        let mut client = ClientSubsystem::new_offline();

        // Create power node with a generator
        let power_node = client.world_mut().add_power_node();
        let network_id = client.world_mut().network_for_node(power_node).unwrap();
        client
            .world_mut()
            .add_constant_generator(network_id, 1000)
            .unwrap();

        // Create segment with an unpowered consumer factory
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(vec![], vec![])),
                power_role: factory_types::PowerRole::consumer(100),
                power_node_id: None,
                network_id: None,
            },
            1,
        );

        let segment = factories_only_segment(factory_arrays);
        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);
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
    fn connect_power_nodes_syncs_cache_immediately() {
        use factory_core::production::factory::{FactoryConfig, Recipe};
        use factory_core::utils::factories_only_segment;

        let mut client = ClientSubsystem::new_offline();

        // Network A: has a generator (powered)
        let node_a = client.world_mut().add_power_node();
        let network_a = client.world_mut().network_for_node(node_a).unwrap();
        client
            .world_mut()
            .add_constant_generator(network_a, 1000)
            .unwrap();

        // Network B: no generator (unpowered)
        let node_b = client.world_mut().add_power_node();
        let network_b = client.world_mut().network_for_node(node_b).unwrap();

        // Create segment with a consumer factory on network B (no power)
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(vec![], vec![])),
                power_role: factory_types::PowerRole::consumer(100),
                power_node_id: Some(node_b),
                network_id: Some(network_b),
            },
            1,
        );

        let segment = factories_only_segment(factory_arrays);
        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);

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
        use factory_core::production::factory::{FactoryConfig, Recipe};
        use factory_core::utils::factories_only_segment;

        let mut client = ClientSubsystem::new_offline();

        // Two connected nodes forming one network
        let node_a = client.world_mut().add_power_node();
        let node_b = client.world_mut().add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        let network = client.world_mut().network_for_node(node_a).unwrap();

        // Generator only on node A's side
        client
            .world_mut()
            .add_constant_generator(network, 1000)
            .unwrap();

        // Factory as a consumer — no power_node_id yet (will attach to node B)
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(vec![], vec![])),
                power_role: factory_types::PowerRole::consumer(100),
                power_node_id: None,
                network_id: None,
            },
            1,
        );

        let segment = factories_only_segment(factory_arrays);
        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);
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

        let mut client = ClientSubsystem::new_offline();

        // Two connected nodes, generator only on A
        let node_a = client.world_mut().add_power_node();
        let node_b = client.world_mut().add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        let network = client.world().network_for_node(node_a).unwrap();
        client
            .world_mut()
            .add_constant_generator(network, 200)
            .unwrap();

        // Consumer factory on node_b
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_b, 100))
            .storage(1000)
            .connect_factory_to_storage(0, 0)
            .build();

        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);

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
    /// Note: `sync_network_merge` does not transfer constant generators from
    /// the absorbed network. The lower-ID network survives. We create the
    /// generator-rich node first so its network survives with its generators.
    #[test]
    fn merge_cache_reports_improved_satisfaction_after_execution() {
        use factory_core::power::POWER_SCALE;
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = ClientSubsystem::new_offline();

        // Create node_b FIRST so it gets the lower PowerNetworkId.
        // Its network will survive the merge, preserving its 100W generator.
        let node_b = client.world_mut().add_power_node();
        let net_b = client.world().network_for_node(node_b).unwrap();
        client
            .world_mut()
            .add_constant_generator(net_b, 100)
            .unwrap();

        // Node A: weak generator (50W), consumer needs 100W → 50%
        let node_a = client.world_mut().add_power_node();
        let net_a = client.world().network_for_node(node_a).unwrap();
        client
            .world_mut()
            .add_constant_generator(net_a, 50)
            .unwrap();

        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
            .storage(1000)
            .connect_factory_to_storage(0, 0)
            .build();

        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_id = FactoryId::new(0, 0);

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

    /// After a split, factory cache should report correct satisfaction for
    /// both sides: 100% for the side with the generator, 0% for the side
    /// without.
    ///
    /// Constant generators live on the PowerNetwork object. After a split,
    /// the original network (node_a's side) keeps its generators while the
    /// new network (node_b's side) starts with none.
    #[test]
    fn split_cache_reports_correct_satisfaction_both_sides() {
        use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

        let mut client = ClientSubsystem::new_offline();

        // Two nodes, connected into one network
        let node_a = client.world_mut().add_power_node();
        let node_b = client.world_mut().add_power_node();
        client.connect_power_nodes(node_a, node_b).unwrap();

        // Generator on the merged network (stays on node_a's side after split)
        let network = client.world().network_for_node(node_a).unwrap();
        client
            .world_mut()
            .add_constant_generator(network, 200)
            .unwrap();

        // Two consumers, one on each node
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 10).with_power_consumer(node_a, 100))
            .factory(FactoryBuilder::source(2, 1, 10).with_power_consumer(node_b, 100))
            .storage(1000)
            .storage(1000)
            .connect_factory_to_storage(0, 0)
            .connect_factory_to_storage(1, 1)
            .build();

        let segment_id = SegmentId::new(0, 0);
        client.add_segment(segment_id, segment).unwrap();

        let factory_a = FactoryId::new(0, 0);
        let factory_b = FactoryId::new(1, 0);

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
}
