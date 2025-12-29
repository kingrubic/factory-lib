//! Authoritative server for factory simulation.
//!
//! The server runs the full `World` simulation and coordinates clients via QUIC.
//! Each client owns a connected segment graph and runs local simulation,
//! receiving only minimal sync data from the server:
//! - Tick advancement signals (lockstep)
//! - Power satisfaction for shared networks
//! - Cross-segment drone flight schedules

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use factory_core::world::World;
use factory_protocol::{
    ClientHello, ClientTickAck, DroneFlightSchedule, ServerTick, ServerWelcome,
};
use factory_types::{PowerNetworkId, SegmentId, Ticks};
use quinn::{Connection, Endpoint, ServerConfig};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

mod tls;

pub use tls::generate_self_signed_cert;

/// Unique identifier for a connected client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub u64);

/// Server configuration.
#[derive(Debug, Clone)]
pub struct ServerSettings {
    /// Address to bind the QUIC endpoint.
    pub bind_addr: SocketAddr,
    /// Maximum number of connected clients.
    pub max_clients: usize,
    /// Tick rate in ticks per second (0 = as fast as possible).
    pub tick_rate: u32,
}

impl Default for ServerSettings {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:4433".parse().unwrap(),
            max_clients: 64,
            tick_rate: 60,
        }
    }
}

/// Represents a connected client and their assigned segments.
struct ClientState {
    /// The QUIC connection to this client.
    connection: Connection,
    /// Segments this client is responsible for simulating.
    assigned_segments: Vec<SegmentId>,
    /// Power networks that are shared with other clients.
    shared_power_networks: Vec<PowerNetworkId>,
    /// Whether the client has acknowledged the current tick.
    tick_acked: bool,
}

/// Message sent from connection handlers to the main server loop.
enum ClientMessage {
    /// New client connected with their hello message.
    Connected {
        client_id: ClientId,
        connection: Connection,
        hello: ClientHello,
    },
    /// Client disconnected.
    Disconnected { client_id: ClientId },
    /// Client acknowledged a tick.
    TickAck {
        client_id: ClientId,
        ack: ClientTickAck,
    },
}

/// The authoritative factory simulation server.
pub struct Server {
    /// The simulation world (authoritative state).
    world: World,
    /// Server settings.
    settings: ServerSettings,
    /// QUIC endpoint.
    endpoint: Option<Endpoint>,
    /// Connected clients.
    clients: HashMap<ClientId, ClientState>,
    /// Current simulation tick.
    current_tick: Ticks,
}

impl Server {
    /// Creates a new server with the given world and settings.
    pub fn new(world: World, settings: ServerSettings) -> Self {
        Self {
            world,
            settings,
            endpoint: None,
            clients: HashMap::new(),
            current_tick: 0,
        }
    }

    /// Creates a new server with default settings.
    pub fn with_world(world: World) -> Self {
        Self::new(world, ServerSettings::default())
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    /// Binds the server to its configured address.
    ///
    /// Uses self-signed certificates for development.
    pub async fn bind(&mut self) -> Result<(), ServerError> {
        let (cert, key) = generate_self_signed_cert()?;
        let server_config = configure_server(cert, key)?;

        let endpoint = Endpoint::server(server_config, self.settings.bind_addr)
            .map_err(|e| ServerError::Bind(e.to_string()))?;

        info!("Server bound to {}", self.settings.bind_addr);
        self.endpoint = Some(endpoint);
        Ok(())
    }

    /// Runs the server main loop.
    ///
    /// This handles:
    /// - Accepting new client connections
    /// - Running the simulation tick loop
    /// - Dispatching tick messages to clients
    /// - Waiting for client acknowledgments (lockstep)
    pub async fn run(&mut self) -> Result<(), ServerError> {
        let endpoint = self.endpoint.take().ok_or(ServerError::NotBound)?;

        let (client_tx, mut client_rx) = mpsc::channel::<ClientMessage>(100);

        // Spawn connection acceptor
        let endpoint_clone = endpoint.clone();
        let client_tx_clone = client_tx.clone();
        tokio::spawn(async move {
            accept_connections(endpoint_clone, client_tx_clone).await;
        });

        info!("Server running, waiting for clients...");

        // Calculate tick interval
        let tick_interval = if self.settings.tick_rate > 0 {
            Some(tokio::time::Duration::from_secs_f64(
                1.0 / self.settings.tick_rate as f64,
            ))
        } else {
            None
        };

        let mut tick_timer = tick_interval.map(tokio::time::interval);

        loop {
            tokio::select! {
                // Handle client messages
                Some(msg) = client_rx.recv() => {
                    self.handle_client_message(msg).await?;
                }

                // Run simulation tick (if we have a tick rate)
                _ = async {
                    if let Some(ref mut timer) = tick_timer {
                        timer.tick().await
                    } else {
                        std::future::pending::<tokio::time::Instant>().await
                    }
                } => {
                    if !self.clients.is_empty() {
                        self.run_tick().await?;
                    }
                }
            }
        }
    }

    /// Handles a message from a client connection handler.
    async fn handle_client_message(&mut self, msg: ClientMessage) -> Result<(), ServerError> {
        match msg {
            ClientMessage::Connected {
                client_id,
                connection,
                hello,
            } => {
                self.handle_client_connect(client_id, connection, hello)
                    .await?;
            }
            ClientMessage::Disconnected { client_id } => {
                self.handle_client_disconnect(client_id);
            }
            ClientMessage::TickAck { client_id, ack } => {
                self.handle_tick_ack(client_id, ack);
            }
        }
        Ok(())
    }

    /// Handles a new client connection.
    async fn handle_client_connect(
        &mut self,
        client_id: ClientId,
        connection: Connection,
        hello: ClientHello,
    ) -> Result<(), ServerError> {
        info!(
            "Client {:?} connected, requested segment {:?}",
            client_id, hello.requested_home_segment
        );

        // Compute the connected segment graph for this client
        let assigned_segments = self.compute_segment_graph(hello.requested_home_segment);

        // Identify shared power networks (networks with consumers/generators in multiple graphs)
        let shared_power_networks = self.compute_shared_power_networks(&assigned_segments);

        // Send welcome message with initial state
        let welcome = self.create_welcome_message(&assigned_segments)?;
        self.send_welcome(&connection, &welcome).await?;

        // Store client state
        self.clients.insert(
            client_id,
            ClientState {
                connection,
                assigned_segments,
                shared_power_networks,
                tick_acked: true, // Ready for first tick
            },
        );

        info!(
            "Client {:?} assigned {} segments",
            client_id,
            self.clients[&client_id].assigned_segments.len()
        );

        Ok(())
    }

    /// Handles a client disconnection.
    fn handle_client_disconnect(&mut self, client_id: ClientId) {
        if self.clients.remove(&client_id).is_some() {
            info!("Client {:?} disconnected", client_id);
        }
    }

    /// Handles a tick acknowledgment from a client.
    fn handle_tick_ack(&mut self, client_id: ClientId, ack: ClientTickAck) {
        if let Some(client) = self.clients.get_mut(&client_id) {
            if ack.tick == self.current_tick {
                client.tick_acked = true;
                debug!("Client {:?} acked tick {}", client_id, ack.tick);
            } else {
                warn!(
                    "Client {:?} acked wrong tick: expected {}, got {}",
                    client_id, self.current_tick, ack.tick
                );
            }
        }
    }

    /// Runs a single simulation tick.
    async fn run_tick(&mut self) -> Result<(), ServerError> {
        // Wait for all clients to ack previous tick
        if !self.all_clients_acked() {
            debug!(
                "Waiting for client acks before tick {}",
                self.current_tick + 1
            );
            return Ok(());
        }

        // Advance the simulation
        self.world.run();
        self.current_tick += 1;

        // Mark all clients as not acked for this tick
        for client in self.clients.values_mut() {
            client.tick_acked = false;
        }

        // Send tick messages to all clients
        let client_ids: Vec<_> = self.clients.keys().copied().collect();
        for client_id in client_ids {
            if let Err(e) = self.send_tick_to_client(client_id).await {
                error!("Failed to send tick to client {:?}: {}", client_id, e);
                // Client will be cleaned up on disconnect
            }
        }

        debug!("Tick {} complete", self.current_tick);
        Ok(())
    }

    /// Checks if all clients have acknowledged the current tick.
    fn all_clients_acked(&self) -> bool {
        self.clients.values().all(|c| c.tick_acked)
    }

    /// Sends a tick message to a specific client.
    async fn send_tick_to_client(&self, client_id: ClientId) -> Result<(), ServerError> {
        let client = self
            .clients
            .get(&client_id)
            .ok_or(ServerError::ClientNotFound(client_id))?;

        // Gather power satisfactions for shared networks
        let shared_power_satisfactions: Vec<_> = client
            .shared_power_networks
            .iter()
            .map(|&net_id| (net_id, self.world.power_satisfaction(net_id)))
            .collect();

        // TODO: Gather cross-segment drone flights that affect this client's segments
        let incoming_drone_flights: Vec<DroneFlightSchedule> = Vec::new();

        let tick_msg = ServerTick {
            tick: self.current_tick,
            shared_power_satisfactions,
            incoming_drone_flights,
        };

        self.send_server_tick(&client.connection, &tick_msg).await
    }

    /// Computes the connected segment graph starting from a home segment.
    ///
    /// Returns all segments reachable via belt edges from the home segment.
    fn compute_segment_graph(&self, home_segment: SegmentId) -> Vec<SegmentId> {
        // For now, just return the home segment
        // TODO: Use SegmentDependencyGraph to find all connected segments
        vec![home_segment]
    }

    /// Computes which power networks are shared between this client's segments
    /// and segments owned by other clients.
    fn compute_shared_power_networks(&self, _segments: &[SegmentId]) -> Vec<PowerNetworkId> {
        // TODO: Analyze which power networks have consumers/generators
        // in segments outside this client's graph
        Vec::new()
    }

    /// Creates a welcome message for a new client.
    fn create_welcome_message(&self, segments: &[SegmentId]) -> Result<ServerWelcome, ServerError> {
        // TODO: Serialize segment snapshots
        Ok(ServerWelcome {
            assigned_segments: segments.to_vec(),
            initial_tick: self.current_tick,
        })
    }

    /// Sends a welcome message to a client.
    async fn send_welcome(
        &self,
        connection: &Connection,
        welcome: &ServerWelcome,
    ) -> Result<(), ServerError> {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(welcome)
            .map_err(|e| ServerError::Serialization(e.to_string()))?;

        let mut send = connection
            .open_uni()
            .await
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        send.write_all(&bytes)
            .await
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        send.finish()
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        Ok(())
    }

    /// Sends a tick message to a client.
    async fn send_server_tick(
        &self,
        connection: &Connection,
        tick: &ServerTick,
    ) -> Result<(), ServerError> {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(tick)
            .map_err(|e| ServerError::Serialization(e.to_string()))?;

        let mut send = connection
            .open_uni()
            .await
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        send.write_all(&bytes)
            .await
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        send.finish()
            .map_err(|e| ServerError::Connection(e.to_string()))?;

        Ok(())
    }
}

/// Server error types.
#[derive(Debug)]
pub enum ServerError {
    /// Failed to bind to address.
    Bind(String),
    /// Server not bound yet.
    NotBound,
    /// TLS/certificate error.
    Tls(String),
    /// Connection error.
    Connection(String),
    /// Serialization error.
    Serialization(String),
    /// Client not found.
    ClientNotFound(ClientId),
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bind(e) => write!(f, "bind error: {}", e),
            Self::NotBound => write!(f, "server not bound"),
            Self::Tls(e) => write!(f, "TLS error: {}", e),
            Self::Connection(e) => write!(f, "connection error: {}", e),
            Self::Serialization(e) => write!(f, "serialization error: {}", e),
            Self::ClientNotFound(id) => write!(f, "client {:?} not found", id),
        }
    }
}

impl std::error::Error for ServerError {}

/// Configures the QUIC server with TLS.
fn configure_server(
    cert: rustls::pki_types::CertificateDer<'static>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<ServerConfig, ServerError> {
    let mut server_crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .map_err(|e| ServerError::Tls(e.to_string()))?;

    server_crypto.alpn_protocols = vec![b"factory-proto".to_vec()];

    let server_config = ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto)
            .map_err(|e| ServerError::Tls(e.to_string()))?,
    ));

    Ok(server_config)
}

/// Accepts incoming connections and spawns handlers.
async fn accept_connections(endpoint: Endpoint, client_tx: mpsc::Sender<ClientMessage>) {
    let mut next_client_id = 0u64;

    while let Some(incoming) = endpoint.accept().await {
        let client_id = ClientId(next_client_id);
        next_client_id += 1;

        let client_tx = client_tx.clone();

        tokio::spawn(async move {
            match incoming.await {
                Ok(connection) => {
                    info!("New connection from {}", connection.remote_address());
                    handle_connection(client_id, connection, client_tx).await;
                }
                Err(e) => {
                    error!("Connection failed: {}", e);
                }
            }
        });
    }
}

/// Handles a single client connection.
async fn handle_connection(
    client_id: ClientId,
    connection: Connection,
    client_tx: mpsc::Sender<ClientMessage>,
) {
    // Wait for client hello on first bidirectional stream
    match connection.accept_bi().await {
        Ok((send, mut recv)) => {
            // Read hello message
            let mut buf = vec![0u8; 1024];
            match recv.read(&mut buf).await {
                Ok(Some(n)) => {
                    match rkyv::access::<factory_protocol::ArchivedClientHello, rkyv::rancor::Error>(
                        &buf[..n],
                    ) {
                        Ok(archived) => {
                            let hello = ClientHello {
                                requested_home_segment: SegmentId(
                                    archived.requested_home_segment.0.to_native() as usize,
                                ),
                                protocol_version: archived.protocol_version.to_native(),
                            };

                            // Notify main loop of new client
                            let _ = client_tx
                                .send(ClientMessage::Connected {
                                    client_id,
                                    connection: connection.clone(),
                                    hello,
                                })
                                .await;

                            // Handle ongoing communication
                            handle_client_streams(client_id, connection, client_tx.clone(), send)
                                .await;
                        }
                        Err(e) => {
                            error!("Failed to parse client hello: {}", e);
                        }
                    }
                }
                Ok(None) => {
                    debug!("Client closed stream before sending hello");
                }
                Err(e) => {
                    error!("Failed to read client hello: {}", e);
                }
            }
        }
        Err(e) => {
            error!("Failed to accept client stream: {}", e);
        }
    }

    // Notify main loop of disconnection
    let _ = client_tx
        .send(ClientMessage::Disconnected { client_id })
        .await;
}

/// Handles ongoing client streams after initial handshake.
async fn handle_client_streams(
    client_id: ClientId,
    connection: Connection,
    client_tx: mpsc::Sender<ClientMessage>,
    _initial_send: quinn::SendStream,
) {
    // Listen for tick acks on unidirectional streams
    loop {
        match connection.accept_uni().await {
            Ok(mut recv) => {
                let mut buf = vec![0u8; 256];
                match recv.read(&mut buf).await {
                    Ok(Some(n)) => {
                        if let Ok(archived) = rkyv::access::<
                            factory_protocol::ArchivedClientTickAck,
                            rkyv::rancor::Error,
                        >(&buf[..n])
                        {
                            let ack = ClientTickAck {
                                tick: archived.tick.to_native(),
                            };
                            let _ = client_tx
                                .send(ClientMessage::TickAck { client_id, ack })
                                .await;
                        }
                    }
                    Ok(None) => continue,
                    Err(e) => {
                        debug!("Stream read error: {}", e);
                        break;
                    }
                }
            }
            Err(e) => {
                debug!("Connection closed: {}", e);
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::world::World;

    #[test]
    fn server_creation() {
        let world = World::new();
        let server = Server::with_world(world);

        assert_eq!(server.current_tick(), 0);
        assert_eq!(server.client_count(), 0);
    }

    #[test]
    fn server_settings_default() {
        let settings = ServerSettings::default();

        assert_eq!(settings.max_clients, 64);
        assert_eq!(settings.tick_rate, 60);
    }
}
