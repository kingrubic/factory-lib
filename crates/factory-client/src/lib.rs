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
//! For rendering, use the unified cache-based observation APIs with sub-tick interpolation:
//!
//! - Factories: `set_observed_factories()` + sync-on-wake + `factory_cache().get(id).progress(render)`
//! - Belts: `belt_cache_mut().get_mut(belt_id).distances(render)`
//!
//! Use [`RenderTick`] for sub-tick interpolation (combines integer tick + fractional component).
//!
//! Belt and factory caches use lazy computation - values are synced on wake events and
//! interpolated on query, enabling smooth rendering between simulation ticks.

mod belt_cache;
mod entity_cache;
mod factory_cache;
mod network;
mod render_tick;
mod services;

pub use belt_cache::{BeltCacheEntry, LocalBeltCache};
pub use entity_cache::EntityCache;
pub use factory_cache::FactoryCacheEntry;
pub use network::NetworkConnection;
pub use render_tick::RenderTick;
pub use services::ClientServices;

// Re-export types from factory-core for convenience
pub use factory_core::world::{AddSegmentError, WokenEntities};

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_protocol::{DroneFlightSchedule, ServerWelcome};
use factory_types::{FactoryId, PowerNetworkId, SegmentId, Ticks};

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
            home_segment: SegmentId::new(0, 0),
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
    /// Incoming drone flights from other clients' segments.
    pub incoming_flights: Vec<DroneFlightSchedule>,
}

/// The factory simulation client.
///
/// Runs full local simulation via `World::run()` and syncs with server.
/// Uses a `World` instance internally for full local simulation, matching
/// the server's execution model.
///
/// Supports two modes:
/// - **Remote client mode**: Created with `Client::new()`, connects to server
/// - **Offline mode**: Created with `Client::new_offline()`, no networking
pub struct Client {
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
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The segment ID already exists
    /// - A factory references a power node that doesn't exist
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) -> Result<(), AddSegmentError> {
        self.world.insert_segment(id, segment)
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

    /// Runs one tick in offline mode.
    ///
    /// Use this for single-player/offline gameplay. Synthesizes TickData internally.
    /// For networked mode, use the `run_tick()`/`wait_for_tick()` protocol instead.
    ///
    /// Belt and factory caches are automatically synced for woken entities.
    pub fn tick(&mut self) -> HashMap<SegmentId, WokenEntities> {
        let tick_data = TickData {
            tick: self.world.current_tick(),
            incoming_flights: vec![],
        };
        self.run_tick(&tick_data).unwrap_or_default()
    }

    /// Runs local simulation for one tick with server-provided tick data.
    ///
    /// Advances all segments via `world.run()` and returns woken entities for cache sync.
    /// Use this in networked mode after receiving tick data from `wait_for_tick()`.
    ///
    /// Belt and factory caches are automatically synced for woken entities.
    pub fn run_tick(
        &mut self,
        tick_data: &TickData,
    ) -> Result<HashMap<SegmentId, WokenEntities>, ClientError> {
        // TODO: Apply incoming drone flights to local segments
        let _ = &tick_data.incoming_flights;

        // Run the full world simulation
        let world_run_span = tracing::info_span!("world_run", tick = tick_data.tick).entered();
        let all_woken = self.world.run();
        world_run_span.exit();

        // Build power satisfaction array for factory sync
        let power_satisfactions = self.build_power_satisfactions();

        // Sync woken entities to caches for rendering
        let sync_woken_span = tracing::info_span!("sync_woken").entered();
        for (segment_id, woken) in &all_woken {
            if let Some(segment_arc) = self.world.segment(*segment_id) {
                let segment = segment_arc.lock().unwrap();
                self.services.sync_woken(
                    *segment_id,
                    woken,
                    segment.belts(),
                    segment.factory_arrays(),
                    &power_satisfactions,
                    segment.current_tick(),
                );
            }
        }
        sync_woken_span.exit();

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

    // === Factory Cache APIs ===

    /// Returns a reference to the factory cache for a segment.
    ///
    /// Use this to query cached factory states with [`RenderTick`] for interpolation.
    pub fn factory_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        self.services.factory_cache(segment_id)
    }

    /// Returns a mutable reference to the factory cache for a segment.
    pub fn factory_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryCacheEntry>> {
        self.services.factory_cache_mut(segment_id)
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which factories are visible.
    /// Factories will be synced automatically when they wake.
    pub fn set_observed_factories(&mut self, segment_id: SegmentId, ids: &[FactoryId]) {
        self.services.set_observed_factories(segment_id, ids);
    }

    /// Adds a factory to the observation set.
    pub fn observe_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.services.observe_factory(segment_id, id);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.services.unobserve_factory(segment_id, id);
    }

    /// Returns observed factory IDs for a segment.
    pub fn observed_factories(&self, segment_id: SegmentId) -> Option<&[FactoryId]> {
        self.services.observed_factories(segment_id)
    }

    /// Cleans up stale entries from the factory cache.
    ///
    /// Call periodically (not every frame) to free memory.
    pub fn cleanup_factory_cache(&mut self, segment_id: SegmentId) {
        self.services.cleanup_factory_cache(segment_id);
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
    fn client_creation() {
        let client = Client::new(ClientSettings::default());

        assert_eq!(client.state(), ConnectionState::Disconnected);
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn client_settings_default() {
        let settings = ClientSettings::default();

        assert_eq!(settings.home_segment, SegmentId::new(0, 0));
        assert!(settings.skip_cert_verification);
    }

    #[test]
    fn tick_data_creation() {
        let tick_data = TickData {
            tick: 100,
            incoming_flights: vec![],
        };

        assert_eq!(tick_data.tick, 100);
        assert!(tick_data.incoming_flights.is_empty());
    }

    #[test]
    fn offline_client_creation() {
        let client = Client::new_offline();
        assert_eq!(client.current_tick(), 0);
    }

    #[test]
    fn offline_client_add_segment_and_tick() {
        let mut client = Client::new_offline();
        let segment = empty_segment();
        let segment_id = SegmentId::new(0, 0);

        client.add_segment(segment_id, segment).unwrap();

        // Run a tick
        let woken = client.tick();
        assert_eq!(woken.len(), 1);
        assert!(woken.contains_key(&segment_id));
    }

    #[test]
    fn offline_client_services_accessible() {
        let client = Client::new_offline();
        assert_eq!(client.services().belt_cache_count(), 0);
        assert_eq!(client.services().factory_cache_count(), 0);
    }
}
