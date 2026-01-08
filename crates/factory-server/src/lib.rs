//! Authoritative server for factory simulation.
//!
//! The server runs the full `World` simulation and coordinates clients via QUIC.
//! Each client owns a connected segment graph and runs local simulation,
//! receiving only minimal sync data from the server:
//! - Tick advancement signals (lockstep)
//! - Power satisfaction for shared networks
//! - Cross-segment drone flight schedules

mod modes;
mod services;
mod tls;

pub use modes::DedicatedServer;
#[cfg(feature = "listen-server")]
pub use modes::ListenServerGame;
pub use services::{ClientMessage, ServerServices};
pub use tls::generate_self_signed_cert;

use factory_core::world::World;
use factory_types::Ticks;
use std::net::SocketAddr;
use tracing::{debug, info};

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

/// The authoritative factory simulation server.
pub struct Server {
    /// The simulation world (authoritative state).
    world: World,
    /// Server settings.
    settings: ServerSettings,
    /// Client management and networking services.
    services: ServerServices,
    /// Current simulation tick.
    current_tick: Ticks,
}

impl Server {
    /// Creates a new server with the given world and settings.
    pub fn new(world: World, settings: ServerSettings) -> Self {
        Self {
            world,
            settings,
            services: ServerServices::new(),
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

    /// Returns a reference to the server services.
    pub fn services(&self) -> &ServerServices {
        &self.services
    }

    /// Returns a mutable reference to the server services.
    pub fn services_mut(&mut self) -> &mut ServerServices {
        &mut self.services
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.services.client_count()
    }

    /// Binds the server to its configured address.
    ///
    /// Uses self-signed certificates for development.
    pub async fn bind(&mut self) -> Result<(), ServerError> {
        self.services.bind(self.settings.bind_addr).await
    }

    /// Runs the server main loop.
    ///
    /// This handles:
    /// - Accepting new client connections
    /// - Running the simulation tick loop
    /// - Dispatching tick messages to clients
    /// - Waiting for client acknowledgments (lockstep)
    pub async fn run(&mut self) -> Result<(), ServerError> {
        // Start accepting connections
        self.services.accept_connections()?;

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
                Some(msg) = self.services.poll_client_message() => {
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
                    if self.services.client_count() > 0 {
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
                self.services
                    .handle_client_connect(
                        client_id,
                        connection,
                        hello,
                        &self.world,
                        self.current_tick,
                    )
                    .await?;
            }
            ClientMessage::Disconnected { client_id } => {
                self.services.handle_client_disconnect(client_id);
            }
            ClientMessage::TickAck { client_id, ack } => {
                self.services
                    .handle_tick_ack(client_id, ack, self.current_tick);
            }
        }
        Ok(())
    }

    /// Runs a single simulation tick.
    async fn run_tick(&mut self) -> Result<(), ServerError> {
        // Wait for all clients to ack previous tick
        if !self.services.all_clients_acked() {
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
        self.services.mark_all_unacked();

        // Broadcast tick to all clients
        self.services
            .broadcast_tick(self.current_tick, &self.world)
            .await?;

        debug!("Tick {} complete", self.current_tick);
        Ok(())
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

    #[test]
    fn server_has_services() {
        let world = World::new();
        let server = Server::with_world(world);

        assert_eq!(server.services().client_count(), 0);
    }
}
