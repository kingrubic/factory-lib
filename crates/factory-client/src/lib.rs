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
mod observation_cache;

pub use belt_cache::{CachedBeltItem, LocalBeltCache, LocalBeltState};
pub use observation_cache::SegmentObservationCache;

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
use factory_protocol::{
    ClientHello, ClientTickAck, DroneFlightSchedule, PROTOCOL_VERSION, ServerWelcome,
};
use factory_types::{BeltId, FactoryId, PowerNetworkId, SegmentId, StorageId, Ticks};
use quinn::{ClientConfig, Connection, Endpoint};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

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
pub struct Client {
    /// Client settings.
    settings: ClientSettings,
    /// QUIC endpoint.
    endpoint: Option<Endpoint>,
    /// Active connection to server.
    connection: Option<Connection>,
    /// Connection state.
    state: ConnectionState,
    /// Assigned segments from server.
    assigned_segments: Vec<SegmentId>,
    /// The simulation world (owns segments, power networks, drone networks).
    world: World,
    /// Channel for receiving server messages.
    tick_rx: Option<mpsc::Receiver<TickData>>,
    /// Per-segment belt position caches for efficient rendering.
    belt_caches: HashMap<SegmentId, LocalBeltCache>,
    /// Per-segment observation caches for factories/belts.
    observation_caches: HashMap<SegmentId, SegmentObservationCache>,
}

impl Client {
    /// Creates a new client with the given settings.
    pub fn new(settings: ClientSettings) -> Self {
        Self {
            settings,
            endpoint: None,
            connection: None,
            state: ConnectionState::Disconnected,
            assigned_segments: Vec::new(),
            world: World::new(),
            tick_rx: None,
            belt_caches: HashMap::new(),
            observation_caches: HashMap::new(),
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
        self.state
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
    pub async fn connect(&mut self) -> Result<ServerWelcome, ClientError> {
        self.state = ConnectionState::Connecting;

        // Create QUIC endpoint
        let client_config = configure_client(self.settings.skip_cert_verification)?;
        let mut endpoint = Endpoint::client("0.0.0.0:0".parse().unwrap())
            .map_err(|e| ClientError::Connection(e.to_string()))?;
        endpoint.set_default_client_config(client_config);

        // Connect to server
        info!("Connecting to server at {}", self.settings.server_addr);
        let connection = endpoint
            .connect(self.settings.server_addr, "localhost")
            .map_err(|e| ClientError::Connection(e.to_string()))?
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        info!("Connected to server");

        // Send hello message
        let (mut send, _recv) = connection
            .open_bi()
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        let hello = ClientHello {
            requested_home_segment: self.settings.home_segment,
            protocol_version: PROTOCOL_VERSION,
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&hello)
            .map_err(|e| ClientError::Serialization(e.to_string()))?;

        send.write_all(&bytes)
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        send.finish()
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        debug!("Sent hello, waiting for welcome");

        // Wait for welcome on unidirectional stream
        let mut welcome_recv = connection
            .accept_uni()
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        let mut buf = vec![0u8; 65536];
        let n = welcome_recv
            .read(&mut buf)
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?
            .ok_or_else(|| ClientError::Protocol("Server closed stream before welcome".into()))?;

        let archived =
            rkyv::access::<factory_protocol::ArchivedServerWelcome, rkyv::rancor::Error>(&buf[..n])
                .map_err(|e| ClientError::Serialization(e.to_string()))?;

        let welcome = ServerWelcome {
            assigned_segments: archived
                .assigned_segments
                .iter()
                .map(|s| SegmentId(s.0.to_native() as usize))
                .collect(),
            initial_tick: archived.initial_tick.to_native(),
        };

        info!(
            "Received welcome: {} segments, tick {}",
            welcome.assigned_segments.len(),
            welcome.initial_tick
        );

        // Store state
        self.assigned_segments = welcome.assigned_segments.clone();
        // Note: World's current_tick starts at 0; server sync will align ticks
        self.endpoint = Some(endpoint);
        self.connection = Some(connection.clone());
        self.state = ConnectionState::Connected;

        // Start tick receiver
        let (tick_tx, tick_rx) = mpsc::channel(16);
        self.tick_rx = Some(tick_rx);

        let conn = connection.clone();
        tokio::spawn(async move {
            receive_ticks(conn, tick_tx).await;
        });

        Ok(welcome)
    }

    /// Waits for the next tick from the server.
    ///
    /// Returns the tick data needed for local simulation.
    /// This blocks until the server sends the next tick.
    pub async fn wait_for_tick(&mut self) -> Result<TickData, ClientError> {
        let rx = self.tick_rx.as_mut().ok_or(ClientError::NotConnected)?;

        rx.recv()
            .await
            .ok_or_else(|| ClientError::Connection("Server connection lost".into()))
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

                // Sync woken belts to cache
                let cache = self.belt_caches.entry(segment_id).or_default();
                cache.sync_woken(&woken.belts, segment.belts(), tick_data.tick);

                all_woken.insert(segment_id, woken);
            }
        }

        Ok(all_woken)
    }

    /// Sends tick acknowledgment to the server.
    pub async fn send_tick_ack(&mut self) -> Result<(), ClientError> {
        let connection = self.connection.as_ref().ok_or(ClientError::NotConnected)?;

        let ack = ClientTickAck {
            tick: self.world.current_tick(),
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&ack)
            .map_err(|e| ClientError::Serialization(e.to_string()))?;

        let mut send = connection
            .open_uni()
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        send.write_all(&bytes)
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        send.finish()
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        debug!("Sent tick ack for tick {}", self.world.current_tick());
        Ok(())
    }

    /// Returns a reference to the belt cache for a segment.
    ///
    /// Use this for per-frame position queries with cheap interpolation.
    pub fn belt_cache(&self, segment_id: SegmentId) -> Option<&LocalBeltCache> {
        self.belt_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the belt cache for a segment.
    pub fn belt_cache_mut(&mut self, segment_id: SegmentId) -> Option<&mut LocalBeltCache> {
        self.belt_caches.get_mut(&segment_id)
    }

    // === Observation Cache APIs ===

    /// Returns a reference to the observation cache for a segment.
    pub fn observation_cache(&self, segment_id: SegmentId) -> Option<&SegmentObservationCache> {
        self.observation_caches.get(&segment_id)
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which factories are visible.
    /// Call `update_observations()` after to populate the state cache.
    pub fn set_observed_factories(&mut self, segment_id: SegmentId, ids: &[FactoryId]) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .set_observed_factories(ids);
    }

    /// Sets the belts to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which belts are visible.
    /// Belt positions are read via `belt_cache().positions_at()`.
    pub fn set_observed_belts(&mut self, segment_id: SegmentId, ids: &[BeltId]) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .set_observed_belts(ids);
    }

    /// Adds a factory to the observation set.
    pub fn observe_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .observe_factory(id);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.unobserve_factory(id);
        }
    }

    /// Adds a belt to the observation set.
    pub fn observe_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .observe_belt(id);
    }

    /// Removes a belt from the observation set.
    pub fn unobserve_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.unobserve_belt(id);
        }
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

        let Some(cache) = self.observation_caches.get_mut(&segment_id) else {
            return;
        };

        // Update factory states in-place
        // Note: We need to access factory_arrays and power_satisfactions while updating cache,
        // so we collect observed IDs first to avoid holding an immutable borrow on cache.
        let factory_arrays = segment.factory_arrays();
        let observed_ids: Vec<_> = cache.observed_factories().to_vec();
        let states = cache.factory_states_mut();
        for id in observed_ids {
            if let Some(state) = factory_arrays.observe_at(id, &power_satisfactions) {
                states.insert(id, state);
            }
        }
    }

    /// Returns the cached factory states for a segment (no allocation).
    ///
    /// Returns `None` if the segment has no observation cache.
    pub fn factory_states(
        &self,
        segment_id: SegmentId,
    ) -> Option<&HashMap<FactoryId, ObservedFactoryState>> {
        self.observation_caches
            .get(&segment_id)
            .map(|c| c.factory_states())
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
        let cache = self.observation_caches.get(&segment_id)?;
        let belt_cache = self.belt_caches.get(&segment_id)?;
        let tick = self.world.current_tick();

        Some(cache.observed_belts().iter().filter_map(move |&belt_id| {
            belt_cache
                .positions_at(belt_id, tick)
                .map(|positions| (belt_id, positions))
        }))
    }

    /// Cleans up stale entries from the observation cache.
    ///
    /// Call periodically (not every frame) to free memory.
    pub fn cleanup_observations(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.cleanup_stale_entries();
        }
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
        if let Some(connection) = self.connection.take() {
            connection.close(0u32.into(), b"client disconnect");
        }
        self.endpoint = None;
        self.tick_rx = None;
        self.state = ConnectionState::Disconnected;
        info!("Disconnected from server");
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.disconnect();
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

/// Configures the QUIC client.
fn configure_client(skip_cert_verification: bool) -> Result<ClientConfig, ClientError> {
    let mut roots = rustls::RootCertStore::empty();

    // Try to load native certs, fall back to empty store
    let cert_result = rustls_native_certs::load_native_certs();
    for cert in cert_result.certs {
        let _ = roots.add(cert);
    }

    let mut client_crypto = if skip_cert_verification {
        rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
            .with_no_client_auth()
    } else {
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth()
    };

    client_crypto.alpn_protocols = vec![b"factory-proto".to_vec()];

    let client_config = ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_crypto)
            .map_err(|e| ClientError::Tls(e.to_string()))?,
    ));

    Ok(client_config)
}

/// Certificate verifier that skips verification (development only).
#[derive(Debug)]
struct SkipServerVerification;

impl rustls::client::danger::ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Receives tick messages from the server.
async fn receive_ticks(connection: Connection, tick_tx: mpsc::Sender<TickData>) {
    loop {
        match connection.accept_uni().await {
            Ok(mut recv) => {
                let mut buf = vec![0u8; 65536];
                match recv.read(&mut buf).await {
                    Ok(Some(n)) => {
                        if let Ok(archived) = rkyv::access::<
                            factory_protocol::ArchivedServerTick,
                            rkyv::rancor::Error,
                        >(&buf[..n])
                        {
                            let tick_data = TickData {
                                tick: archived.tick.to_native(),
                                power_satisfactions: archived
                                    .shared_power_satisfactions
                                    .iter()
                                    .map(|tuple| {
                                        (
                                            PowerNetworkId(tuple.0.0.to_native() as usize),
                                            tuple.1.to_native(),
                                        )
                                    })
                                    .collect(),
                                incoming_flights: archived
                                    .incoming_drone_flights
                                    .iter()
                                    .map(|f| DroneFlightSchedule {
                                        flight_id: factory_types::FlightId(
                                            f.flight_id.0.to_native() as usize,
                                        ),
                                        origin_station: factory_types::GlobalStationId {
                                            segment_id: SegmentId(
                                                f.origin_station.segment_id.0.to_native() as usize,
                                            ),
                                            local_id: factory_types::SegmentLocalStationId(
                                                f.origin_station.local_id.0.to_native(),
                                            ),
                                        },
                                        destination_station: factory_types::GlobalStationId {
                                            segment_id: SegmentId(
                                                f.destination_station.segment_id.0.to_native()
                                                    as usize,
                                            ),
                                            local_id: factory_types::SegmentLocalStationId(
                                                f.destination_station.local_id.0.to_native(),
                                            ),
                                        },
                                        cargo_item: f.cargo_item.to_native(),
                                        cargo_count: f.cargo_count.to_native(),
                                        arrival_tick: f.arrival_tick.to_native(),
                                        departure_tick: f.departure_tick.to_native(),
                                    })
                                    .collect(),
                            };

                            if tick_tx.send(tick_data).await.is_err() {
                                debug!("Tick receiver dropped, stopping");
                                break;
                            }
                        }
                    }
                    Ok(None) => continue,
                    Err(e) => {
                        error!("Stream read error: {}", e);
                        break;
                    }
                }
            }
            Err(e) => {
                error!("Connection error: {}", e);
                break;
            }
        }
    }
}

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
