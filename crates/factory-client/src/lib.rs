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
pub use factory_core::production::FactoryBufferInfo;
pub use factory_core::world::AddSegmentError;
pub use factory_core::world::segment::EntitiesToSync;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_protocol::DroneFlightSchedule;
use factory_types::{
    FactoryId, FactoryRef, ItemType, PowerNetworkId, RouterRef, SegmentId, StorageRef, Ticks,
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
}
