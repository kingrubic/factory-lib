//! Client library for factory simulation networking.
//!
//! This library is designed for integration with game engines (Bevy, Godot).
//! The client runs local simulation of its assigned segment graph and syncs
//! with the server using lockstep tick synchronization.
//!
//! ## Usage
//!
//! 1. Create a `Client` with server address
//! 2. Call `connect()` to establish connection and receive assigned segments
//! 3. Each tick:
//!    - Call `wait_for_tick()` to receive server sync data
//!    - Call `run_tick()` to advance local simulation
//!    - Call `send_tick_ack()` to acknowledge tick completion
//!
//! ## Observation API
//!
//! For rendering, use the observation APIs to get current state:
//!
//! - Factory/Storage/Flight: `observe_segment()` returns scalar entity states
//! - Belts: `belt_cache().positions_at()` returns interpolated item positions
//!
//! Belt positions are cached client-locally and synced on wake events for
//! efficient per-frame rendering without re-iterating item queues.

mod belt_cache;
mod modes;
mod network;
mod observation_cache;
mod services;

pub use belt_cache::{CachedBeltItem, LocalBeltCache, LocalBeltState};
pub use modes::SinglePlayerGame;
pub use network::NetworkConnection;
pub use observation_cache::SegmentObservationCache;
pub use services::ClientServices;

// Re-export observation types from factory-core for convenience
pub use factory_core::logistics::ObservedStorageState;
pub use factory_core::production::ObservedFactoryState;
pub use factory_core::world::WokenEntities;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_protocol::{DroneFlightSchedule, ServerWelcome};
use factory_types::{BeltId, FactoryId, PowerNetworkId, SegmentId, StorageId, Ticks};

/// Client configuration.
#[derive(Debug, Clone)]
pub struct ClientSettings {
    /// Server address to connect to.
    pub server_addr: SocketAddr,
    /// Home segment to request from server.
    pub home_segment: SegmentId,
    /// Whether to skip TLS certificate verification (development only).
    pub skip_cert_verification: bool,
}

impl Default for ClientSettings {
    fn default() -> Self {
        Self {
            server_addr: "127.0.0.1:4433".parse().unwrap(),
            home_segment: SegmentId(0),
            skip_cert_verification: true,
        }
    }
}

/// Current state of the client connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Not connected to server.
    Disconnected,
    /// Connecting to server.
    Connecting,
    /// Connected and synchronized.
    Connected,
    /// Connection lost, attempting to reconnect.
    Reconnecting,
}

/// Data received from server for a tick.
#[derive(Debug, Clone)]
pub struct TickData {
    /// Current tick number.
    pub tick: Ticks,
    /// Power satisfaction for shared networks.
    pub power_satisfactions: HashMap<PowerNetworkId, u64>,
    /// Incoming drone flights from other clients' segments.
    pub incoming_flights: Vec<DroneFlightSchedule>,
}

/// Combined observation result for rendering scalar entities.
///
/// Belt observation is handled separately via `LocalBeltCache` for efficient
/// per-frame position interpolation.
#[derive(Debug, Clone)]
pub struct SegmentObservation {
    /// Tick at which observation was taken.
    pub tick: Ticks,
    /// Observed factory states (includes power satisfaction).
    pub factory_states: Vec<ObservedFactoryState>,
    /// Observed storage states.
    pub storage_states: Vec<ObservedStorageState>,
}

/// The factory simulation client.
///
/// Runs local simulation of assigned segments and syncs with server.
/// Uses a `World` instance internally for full local simulation, matching
/// the server's execution model.
///
/// Supports two modes:
/// - **Remote client mode**: Created with `Client::new()`, connects to server
/// - **Offline mode**: Created with `Client::new_offline()`, no networking
pub struct Client {
    /// Assigned segments from server (or manually assigned for offline).
    assigned_segments: Vec<SegmentId>,
    /// The simulation world (owns segments, power networks, drone networks).
    world: World,
    /// Rendering and observation services.
    services: ClientServices,
    /// Network connection (None for offline mode).
    network: Option<NetworkConnection>,
}

impl Client {
    /// Creates a new client for remote mode with the given settings.
    ///
    /// Call `connect()` to establish connection to the server.
    pub fn new(settings: ClientSettings) -> Self {
        Self {
            assigned_segments: Vec::new(),
            world: World::new(),
            services: ClientServices::new(),
            network: Some(NetworkConnection::new(settings)),
        }
    }

    /// Creates a new client for offline/single-player mode.
    ///
    /// No networking - use `world_mut()` to add segments directly.
    pub fn new_offline() -> Self {
        Self {
            assigned_segments: Vec::new(),
            world: World::new(),
            services: ClientServices::new(),
            network: None,
        }
    }

    /// Creates a new client with default settings.
    pub fn with_server(server_addr: SocketAddr) -> Self {
        Self::new(ClientSettings {
            server_addr,
            ..Default::default()
        })
    }

    /// Returns the current connection state.
    pub fn state(&self) -> ConnectionState {
        self.network
            .as_ref()
            .map(|n| n.state())
            .unwrap_or(ConnectionState::Disconnected)
    }

    /// Returns a reference to the client services.
    pub fn services(&self) -> &ClientServices {
        &self.services
    }

    /// Returns a mutable reference to the client services.
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.services
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.world.current_tick()
    }

    /// Returns the assigned segment IDs.
    pub fn assigned_segments(&self) -> &[SegmentId] {
        &self.assigned_segments
    }

    /// Returns a reference to the underlying World.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the underlying World.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns an Arc to a local segment for locking.
    ///
    /// The segment is wrapped in `Arc<Mutex<>>` for thread-safe access.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.world.segment(id)
    }

    /// Adds a segment to the client's local state with a specific ID.
    ///
    /// Call this after receiving the welcome message to populate segments
    /// with server-assigned IDs.
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) {
        self.world
            .insert_segment(id, segment)
            .expect("duplicate segment ID");
    }

    /// Adds a power network to the client's local state with a specific ID.
    pub fn add_power_network(&mut self, id: PowerNetworkId, network: PowerNetwork) {
        self.world
            .insert_power_network(id, network)
            .expect("duplicate power network ID");
    }

    /// Connects to the server.
    ///
    /// Returns the welcome message containing assigned segments.
    /// Only available in remote client mode.
    pub async fn connect(&mut self) -> Result<ServerWelcome, ClientError> {
        let network = self.network.as_mut().ok_or(ClientError::NotConnected)?;
        let welcome = network.connect().await?;
        self.assigned_segments = welcome.assigned_segments.clone();
        Ok(welcome)
    }

    /// Waits for the next tick from the server.
    ///
    /// Returns the tick data needed for local simulation.
    /// This blocks until the server sends the next tick.
    /// Only available in remote client mode.
    pub async fn wait_for_tick(&mut self) -> Result<TickData, ClientError> {
        let network = self.network.as_mut().ok_or(ClientError::NotConnected)?;
        network.wait_for_tick().await
    }

    /// Runs local simulation for one tick.
    ///
    /// Advances all assigned segments and returns woken entities for cache sync.
    ///
    /// Belt caches are automatically synced for woken belts.
    ///
    /// Note: Currently runs segments directly rather than via `world.run()` to
    /// capture per-segment `WokenEntities`. Future versions may add parallel
    /// execution support.
    pub fn run_tick(
        &mut self,
        tick_data: &TickData,
    ) -> Result<HashMap<SegmentId, WokenEntities>, ClientError> {
        // TODO: Apply power satisfactions to local networks
        // PowerNetwork doesn't currently support external satisfaction updates.
        // For shared networks, we'd need to inject the server's satisfaction value.
        let _ = &tick_data.power_satisfactions;

        // TODO: Apply incoming drone flights to local segments

        // Run each assigned segment and collect woken entities
        // Note: Using direct segment.run() instead of world.run() to capture
        // WokenEntities for cache synchronization
        let mut all_woken = HashMap::new();
        for &segment_id in self.assigned_segments.clone().iter() {
            if let Some(segment_arc) = self.world.segment(segment_id) {
                let mut segment = segment_arc.lock().unwrap();

                // Build power network refs (empty for now - power networks in World
                // use Arc<RwLock<>> which can't be easily converted to &[&PowerNetwork])
                let woken = segment.run(&[]);

                // Sync woken belts to services cache
                self.services
                    .sync_woken_belts(segment_id, &woken, segment.belts(), tick_data.tick);

                all_woken.insert(segment_id, woken);
            }
        }

        Ok(all_woken)
    }

    /// Sends tick acknowledgment to the server.
    /// Only available in remote client mode.
    pub async fn send_tick_ack(&mut self) -> Result<(), ClientError> {
        let network = self.network.as_mut().ok_or(ClientError::NotConnected)?;
        let tick = self.world.current_tick();
        network.send_tick_ack(tick).await
    }

    /// Returns a reference to the belt cache for a segment.
    ///
    /// Use this for per-frame position queries with cheap interpolation.
    pub fn belt_cache(&self, segment_id: SegmentId) -> Option<&LocalBeltCache> {
        self.services.belt_cache(segment_id)
    }

    /// Returns a mutable reference to the belt cache for a segment.
    pub fn belt_cache_mut(&mut self, segment_id: SegmentId) -> Option<&mut LocalBeltCache> {
        self.services.belt_cache_mut(segment_id)
    }

    // === Observation Cache APIs ===

    /// Returns a reference to the observation cache for a segment.
    pub fn observation_cache(&self, segment_id: SegmentId) -> Option<&SegmentObservationCache> {
        self.services.observation_cache(segment_id)
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which factories are visible.
    /// Call `update_observations()` after to populate the state cache.
    pub fn set_observed_factories(&mut self, segment_id: SegmentId, ids: &[FactoryId]) {
        self.services.set_observed_factories(segment_id, ids);
    }

    /// Sets the belts to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which belts are visible.
    /// Belt positions are read via `belt_cache().positions_at()`.
    pub fn set_observed_belts(&mut self, segment_id: SegmentId, ids: &[BeltId]) {
        self.services.set_observed_belts(segment_id, ids);
    }

    /// Adds a factory to the observation set.
    pub fn observe_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.services.observe_factory(segment_id, id);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.services.unobserve_factory(segment_id, id);
    }

    /// Adds a belt to the observation set.
    pub fn observe_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        self.services.observe_belt(segment_id, id);
    }

    /// Removes a belt from the observation set.
    pub fn unobserve_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        self.services.unobserve_belt(segment_id, id);
    }

    /// Updates all observed factory states for a segment.
    ///
    /// Call this after `run_tick()` to refresh cached states.
    /// States are updated in-place to avoid allocations.
    pub fn update_observations(&mut self, segment_id: SegmentId) {
        let Some(segment_arc) = self.world.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().unwrap();

        // Build power satisfaction array from world's power networks
        let power_satisfactions = self.build_power_satisfactions();

        self.services.update_factory_observations(
            segment_id,
            segment.factory_arrays(),
            &power_satisfactions,
        );
    }

    /// Returns the cached factory states for a segment (no allocation).
    ///
    /// Returns `None` if the segment has no observation cache.
    pub fn factory_states(
        &self,
        segment_id: SegmentId,
    ) -> Option<&HashMap<FactoryId, ObservedFactoryState>> {
        self.services.factory_states(segment_id)
    }

    /// Iterates over observed belt positions for a segment.
    ///
    /// Yields `(BeltId, Iterator<BeltItemPosition>)` for each observed belt.
    /// Belt positions are interpolated from the belt cache.
    pub fn observed_belt_positions(
        &self,
        segment_id: SegmentId,
    ) -> Option<
        impl Iterator<
            Item = (
                BeltId,
                impl Iterator<Item = factory_core::logistics::BeltItemPosition> + '_,
            ),
        > + '_,
    > {
        self.services
            .observed_belt_positions(segment_id, self.world.current_tick())
    }

    /// Cleans up stale entries from the observation cache.
    ///
    /// Call periodically (not every frame) to free memory.
    pub fn cleanup_observations(&mut self, segment_id: SegmentId) {
        self.services.cleanup_observations(segment_id);
    }

    /// Builds the power satisfaction array from the world's power networks.
    fn build_power_satisfactions(&self) -> Vec<u64> {
        // Use World's power_satisfaction method for each network ID
        // This handles sparse network IDs correctly
        let max_network_id = self.world.power_network_count();
        (0..max_network_id)
            .map(|i| self.world.power_satisfaction(PowerNetworkId(i)))
            .collect()
    }

    // === Legacy Observation API ===

    /// Observes scalar entity states for rendering (one-shot, allocates).
    ///
    /// This observes factories and storages. Factory states include power satisfaction
    /// from the client's local power networks.
    /// Belt observation should use `belt_cache().positions_at()` instead
    /// for efficient per-frame interpolation.
    ///
    /// # Arguments
    /// * `segment_id` - Segment to observe
    /// * `factory_ids` - Factory IDs to observe (e.g., visible to camera)
    /// * `storage_ids` - Storage IDs to observe (e.g., visible to camera)
    ///
    /// # Returns
    /// `None` if the segment doesn't exist, otherwise observed states.
    pub fn observe_segment(
        &self,
        segment_id: SegmentId,
        factory_ids: &[FactoryId],
        storage_ids: &[StorageId],
    ) -> Option<SegmentObservation> {
        let segment_arc = self.world.segment(segment_id)?;
        let segment = segment_arc.lock().unwrap();
        let tick = self.world.current_tick();

        // Build power satisfaction array from world's power networks
        let power_satisfactions = self.build_power_satisfactions();

        // Observe factories with power satisfaction
        let factory_states = segment
            .factory_arrays()
            .observe_batch(factory_ids, &power_satisfactions);

        // Observe storages
        let storages = segment.storages();
        let storage_states: Vec<_> = storage_ids
            .iter()
            .filter_map(|&id| storages.get(id.idx()).map(|s| s.observe(id)))
            .collect();

        Some(SegmentObservation {
            tick,
            factory_states,
            storage_states,
        })
    }

    /// Disconnects from the server.
    pub fn disconnect(&mut self) {
        if let Some(network) = self.network.as_mut() {
            network.disconnect();
        }
    }
}

/// Client error types.
#[derive(Debug)]
pub enum ClientError {
    /// Connection error.
    Connection(String),
    /// Not connected to server.
    NotConnected,
    /// Protocol error.
    Protocol(String),
    /// Serialization error.
    Serialization(String),
    /// TLS error.
    Tls(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connection(e) => write!(f, "connection error: {}", e),
            Self::NotConnected => write!(f, "not connected to server"),
            Self::Protocol(e) => write!(f, "protocol error: {}", e),
            Self::Serialization(e) => write!(f, "serialization error: {}", e),
            Self::Tls(e) => write!(f, "TLS error: {}", e),
        }
    }
}

impl std::error::Error for ClientError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_creation() {
        let client = Client::new(ClientSettings::default());

        assert_eq!(client.state(), ConnectionState::Disconnected);
        assert_eq!(client.current_tick(), 0);
        assert!(client.assigned_segments().is_empty());
    }

    #[test]
    fn client_settings_default() {
        let settings = ClientSettings::default();

        assert_eq!(settings.home_segment, SegmentId(0));
        assert!(settings.skip_cert_verification);
    }

    #[test]
    fn tick_data_creation() {
        let tick_data = TickData {
            tick: 100,
            power_satisfactions: HashMap::from([(PowerNetworkId(0), 65536)]),
            incoming_flights: vec![],
        };

        assert_eq!(tick_data.tick, 100);
        assert_eq!(tick_data.power_satisfactions.len(), 1);
    }
}
