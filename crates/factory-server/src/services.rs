//! Server-side client management and broadcasting services.
//!
//! This module contains `ServerServices`, which manages client connections,
//! message handling, and broadcasting. It does NOT own the World - it receives
//! references to World data for computing segment graphs and power networks.
//!
//! Used by dedicated servers and listen servers.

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

use crate::{ClientId, ServerError, generate_self_signed_cert};

/// Represents a connected client and their assigned segments.
pub(crate) struct ClientState {
    /// The QUIC connection to this client.
    pub connection: Connection,
    /// Segments this client is responsible for simulating.
    pub assigned_segments: Vec<SegmentId>,
    /// Power networks that are shared with other clients.
    pub shared_power_networks: Vec<PowerNetworkId>,
    /// Whether the client has acknowledged the current tick.
    pub tick_acked: bool,
}

/// Message sent from connection handlers to the main server loop.
pub enum ClientMessage {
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

/// Server-side client management and broadcasting services.
///
/// Does NOT own World - receives references for computing segment graphs
/// and power satisfactions.
pub struct ServerServices {
    /// QUIC endpoint.
    endpoint: Option<Endpoint>,
    /// Connected clients.
    clients: HashMap<ClientId, ClientState>,
    /// Channel for receiving client messages.
    client_rx: Option<mpsc::Receiver<ClientMessage>>,
    /// Channel sender for spawned connection handlers.
    client_tx: Option<mpsc::Sender<ClientMessage>>,
}

impl Default for ServerServices {
    fn default() -> Self {
        Self::new()
    }
}

impl ServerServices {
    /// Creates new empty server services.
    pub fn new() -> Self {
        Self {
            endpoint: None,
            clients: HashMap::new(),
            client_rx: None,
            client_tx: None,
        }
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    /// Returns whether all clients have acknowledged the current tick.
    pub fn all_clients_acked(&self) -> bool {
        self.clients.values().all(|c| c.tick_acked)
    }

    /// Marks all clients as not having acknowledged the current tick.
    pub fn mark_all_unacked(&mut self) {
        for client in self.clients.values_mut() {
            client.tick_acked = false;
        }
    }

    /// Returns the assigned segments for a client.
    pub fn client_segments(&self, client_id: ClientId) -> Option<&[SegmentId]> {
        self.clients
            .get(&client_id)
            .map(|c| c.assigned_segments.as_slice())
    }

    /// Binds the server to the given address.
    ///
    /// Uses self-signed certificates for development.
    pub async fn bind(&mut self, bind_addr: SocketAddr) -> Result<(), ServerError> {
        let (cert, key) = generate_self_signed_cert()?;
        let server_config = configure_server(cert, key)?;

        let endpoint = Endpoint::server(server_config, bind_addr)
            .map_err(|e| ServerError::Bind(e.to_string()))?;

        info!("Server services bound to {}", bind_addr);
        self.endpoint = Some(endpoint);

        // Create message channel
        let (client_tx, client_rx) = mpsc::channel::<ClientMessage>(100);
        self.client_tx = Some(client_tx);
        self.client_rx = Some(client_rx);

        Ok(())
    }

    /// Starts accepting client connections in the background.
    ///
    /// Must call `bind()` first.
    pub fn accept_connections(&mut self) -> Result<(), ServerError> {
        let endpoint = self.endpoint.clone().ok_or(ServerError::NotBound)?;
        let client_tx = self.client_tx.clone().ok_or(ServerError::NotBound)?;

        tokio::spawn(async move {
            accept_connections_loop(endpoint, client_tx).await;
        });

        info!("Server accepting connections...");
        Ok(())
    }

    /// Polls for the next client message.
    ///
    /// Returns `None` if no message is available.
    pub async fn poll_client_message(&mut self) -> Option<ClientMessage> {
        let rx = self.client_rx.as_mut()?;
        rx.recv().await
    }

    /// Tries to receive a client message without blocking.
    pub fn try_recv_client_message(&mut self) -> Option<ClientMessage> {
        let rx = self.client_rx.as_mut()?;
        rx.try_recv().ok()
    }

    /// Handles a client connection message.
    ///
    /// Computes segment graph and sends welcome message.
    pub async fn handle_client_connect(
        &mut self,
        client_id: ClientId,
        connection: Connection,
        hello: ClientHello,
        world: &World,
        current_tick: Ticks,
    ) -> Result<(), ServerError> {
        info!(
            "Client {:?} connected, requested segment {:?}",
            client_id, hello.requested_home_segment
        );

        // Compute the connected segment graph for this client
        let assigned_segments = self.compute_segment_graph(hello.requested_home_segment, world);

        // Identify shared power networks
        let shared_power_networks = self.compute_shared_power_networks(&assigned_segments, world);

        // Send welcome message
        let welcome = ServerWelcome {
            assigned_segments: assigned_segments.clone(),
            initial_tick: current_tick,
        };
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
    pub fn handle_client_disconnect(&mut self, client_id: ClientId) {
        if self.clients.remove(&client_id).is_some() {
            info!("Client {:?} disconnected", client_id);
        }
    }

    /// Handles a tick acknowledgment from a client.
    pub fn handle_tick_ack(
        &mut self,
        client_id: ClientId,
        ack: ClientTickAck,
        current_tick: Ticks,
    ) {
        if let Some(client) = self.clients.get_mut(&client_id) {
            if ack.tick == current_tick {
                client.tick_acked = true;
                debug!("Client {:?} acked tick {}", client_id, ack.tick);
            } else {
                warn!(
                    "Client {:?} acked wrong tick: expected {}, got {}",
                    client_id, current_tick, ack.tick
                );
            }
        }
    }

    /// Broadcasts a tick message to all connected clients.
    pub async fn broadcast_tick(&self, tick: Ticks, world: &World) -> Result<(), ServerError> {
        for (&client_id, client) in &self.clients {
            if let Err(e) = self
                .send_tick_to_client(client_id, client, tick, world)
                .await
            {
                error!("Failed to send tick to client {:?}: {}", client_id, e);
                // Client will be cleaned up on disconnect
            }
        }
        Ok(())
    }

    /// Sends a tick message to a specific client.
    async fn send_tick_to_client(
        &self,
        client_id: ClientId,
        client: &ClientState,
        tick: Ticks,
        world: &World,
    ) -> Result<(), ServerError> {
        // Gather power satisfactions for shared networks
        let shared_power_satisfactions: Vec<_> = client
            .shared_power_networks
            .iter()
            .map(|&net_id| (net_id, world.power_satisfaction(net_id)))
            .collect();

        // TODO: Gather cross-segment drone flights
        let incoming_drone_flights: Vec<DroneFlightSchedule> = Vec::new();

        let tick_msg = ServerTick {
            tick,
            shared_power_satisfactions,
            incoming_drone_flights,
        };

        self.send_server_tick(&client.connection, &tick_msg).await?;
        debug!("Sent tick {} to client {:?}", tick, client_id);
        Ok(())
    }

    /// Computes the connected segment graph starting from a home segment.
    fn compute_segment_graph(&self, home_segment: SegmentId, _world: &World) -> Vec<SegmentId> {
        // For now, just return the home segment
        // TODO: Use SegmentDependencyGraph to find all connected segments
        vec![home_segment]
    }

    /// Computes which power networks are shared between client segments.
    fn compute_shared_power_networks(
        &self,
        _segments: &[SegmentId],
        _world: &World,
    ) -> Vec<PowerNetworkId> {
        // TODO: Analyze which power networks have consumers/generators
        // in segments outside this client's graph
        Vec::new()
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
async fn accept_connections_loop(endpoint: Endpoint, client_tx: mpsc::Sender<ClientMessage>) {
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

    #[test]
    fn new_services_are_empty() {
        let services = ServerServices::new();
        assert_eq!(services.client_count(), 0);
        assert!(services.all_clients_acked()); // No clients = all acked
    }

    #[test]
    fn default_creates_empty_services() {
        let services = ServerServices::default();
        assert_eq!(services.client_count(), 0);
    }
}
