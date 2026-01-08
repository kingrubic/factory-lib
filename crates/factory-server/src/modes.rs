//! Server game mode composition patterns.
//!
//! This module provides:
//! - `ListenServerGame` - Host plays while serving remote clients (requires "listen-server" feature)
//! - `DedicatedServer` - Headless server for remote clients only

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_types::{PowerNetworkId, SegmentId, Ticks};
use tracing::{debug, info};

use crate::{ClientMessage, ServerError, ServerServices, ServerSettings};

#[cfg(feature = "listen-server")]
use factory_client::ClientServices;

/// Listen server game mode.
///
/// Combines a World (authoritative simulation), ClientServices (host rendering),
/// and ServerServices (remote client management) for a player-hosted multiplayer game.
///
/// The host player has direct World access (zero latency), while remote clients
/// receive tick updates via QUIC.
///
/// # Example
///
/// ```ignore
/// use factory_server::ListenServerGame;
/// use factory_core::world::World;
///
/// let world = World::new();
/// // ... populate world ...
///
/// let mut game = ListenServerGame::new(world, ServerSettings::default());
/// game.bind().await?;
///
/// loop {
///     game.tick().await?;
///     // Host rendering via game.host_services()
/// }
/// ```
#[cfg(feature = "listen-server")]
pub struct ListenServerGame {
    /// The simulation world (authoritative state).
    world: World,
    /// Host player's rendering and observation services.
    host_services: ClientServices,
    /// Remote client management and networking.
    server_services: ServerServices,
    /// Server settings.
    settings: ServerSettings,
    /// Current simulation tick.
    current_tick: Ticks,
    /// Segment IDs being simulated.
    segment_ids: Vec<SegmentId>,
}

#[cfg(feature = "listen-server")]
impl ListenServerGame {
    /// Creates a new listen server game.
    pub fn new(world: World, settings: ServerSettings) -> Self {
        let segment_ids: Vec<_> = world.segment_ids().collect();
        Self {
            world,
            host_services: ClientServices::new(),
            server_services: ServerServices::new(),
            settings,
            current_tick: 0,
            segment_ids,
        }
    }

    /// Creates a listen server with default settings.
    pub fn with_world(world: World) -> Self {
        Self::new(world, ServerSettings::default())
    }

    /// Binds the server to its configured address and starts accepting connections.
    pub async fn bind(&mut self) -> Result<(), ServerError> {
        self.server_services.bind(self.settings.bind_addr).await?;
        self.server_services.accept_connections()?;
        info!(
            "Listen server running on {}, waiting for clients...",
            self.settings.bind_addr
        );
        Ok(())
    }

    /// Runs one simulation tick and broadcasts to remote clients.
    ///
    /// This method:
    /// 1. Polls and handles remote client messages
    /// 2. Waits for lockstep acknowledgments (if clients connected)
    /// 3. Runs the authoritative simulation
    /// 4. Broadcasts tick to remote clients
    /// 5. Syncs host rendering caches
    pub async fn tick(&mut self) -> Result<(), ServerError> {
        // Poll remote client messages
        while let Some(msg) = self.server_services.try_recv_client_message() {
            self.handle_client_message(msg).await?;
        }

        // Check lockstep (only if clients are connected)
        if self.server_services.client_count() > 0 && !self.server_services.all_clients_acked() {
            debug!(
                "Waiting for client acks before tick {}",
                self.current_tick + 1
            );
            return Ok(());
        }

        // Run each segment
        for &segment_id in &self.segment_ids.clone() {
            if let Some(segment_arc) = self.world.segment(segment_id) {
                let mut segment = segment_arc.lock().unwrap();

                // Run simulation
                let woken = segment.run(&[]);

                // Sync host rendering caches
                let tick = segment.current_tick();
                self.host_services
                    .sync_woken_belts(segment_id, &woken, segment.belts(), tick);
            }
        }

        self.current_tick += 1;

        // Broadcast to remote clients
        if self.server_services.client_count() > 0 {
            self.server_services.mark_all_unacked();
            self.server_services
                .broadcast_tick(self.current_tick, &self.world)
                .await?;
        }

        debug!("Listen server tick {} complete", self.current_tick);
        Ok(())
    }

    /// Handles a message from a remote client.
    async fn handle_client_message(&mut self, msg: ClientMessage) -> Result<(), ServerError> {
        match msg {
            ClientMessage::Connected {
                client_id,
                connection,
                hello,
            } => {
                self.server_services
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
                self.server_services.handle_client_disconnect(client_id);
            }
            ClientMessage::TickAck { client_id, ack } => {
                self.server_services
                    .handle_tick_ack(client_id, ack, self.current_tick);
            }
        }
        Ok(())
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns a reference to the host player's services.
    pub fn host_services(&self) -> &ClientServices {
        &self.host_services
    }

    /// Returns a mutable reference to the host player's services.
    pub fn host_services_mut(&mut self) -> &mut ClientServices {
        &mut self.host_services
    }

    /// Returns a reference to the server services.
    pub fn server_services(&self) -> &ServerServices {
        &self.server_services
    }

    /// Returns a mutable reference to the server services.
    pub fn server_services_mut(&mut self) -> &mut ServerServices {
        &mut self.server_services
    }

    /// Returns the segment IDs being simulated.
    pub fn segment_ids(&self) -> &[SegmentId] {
        &self.segment_ids
    }

    /// Returns an Arc to a segment for direct access.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.world.segment(id)
    }

    /// Adds a segment to the game.
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) {
        self.world
            .insert_segment(id, segment)
            .expect("duplicate segment ID");
        self.segment_ids.push(id);
    }

    /// Adds a power network to the game.
    pub fn add_power_network(&mut self, id: PowerNetworkId, network: PowerNetwork) {
        self.world
            .insert_power_network(id, network)
            .expect("duplicate power network ID");
    }

    /// Returns the number of connected remote clients.
    pub fn remote_client_count(&self) -> usize {
        self.server_services.client_count()
    }
}

/// Dedicated server game mode.
///
/// Headless server that runs the authoritative simulation and serves
/// remote clients. No local rendering.
///
/// # Example
///
/// ```ignore
/// use factory_server::DedicatedServer;
/// use factory_core::world::World;
///
/// let world = World::new();
/// // ... populate world ...
///
/// let mut server = DedicatedServer::new(world, ServerSettings::default());
/// server.run().await?;
/// ```
pub struct DedicatedServer {
    /// The simulation world (authoritative state).
    world: World,
    /// Client management and networking.
    services: ServerServices,
    /// Server settings.
    settings: ServerSettings,
    /// Current simulation tick.
    current_tick: Ticks,
}

impl DedicatedServer {
    /// Creates a new dedicated server.
    pub fn new(world: World, settings: ServerSettings) -> Self {
        Self {
            world,
            services: ServerServices::new(),
            settings,
            current_tick: 0,
        }
    }

    /// Creates a dedicated server with default settings.
    pub fn with_world(world: World) -> Self {
        Self::new(world, ServerSettings::default())
    }

    /// Binds the server and starts accepting connections.
    pub async fn bind(&mut self) -> Result<(), ServerError> {
        self.services.bind(self.settings.bind_addr).await?;
        self.services.accept_connections()?;
        info!(
            "Dedicated server running on {}, waiting for clients...",
            self.settings.bind_addr
        );
        Ok(())
    }

    /// Runs the server main loop.
    ///
    /// This is a blocking call that handles:
    /// - Accepting new client connections
    /// - Running the simulation tick loop
    /// - Dispatching tick messages to clients
    /// - Waiting for client acknowledgments (lockstep)
    pub async fn run(&mut self) -> Result<(), ServerError> {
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

    /// Handles a client message.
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

        debug!("Dedicated server tick {} complete", self.current_tick);
        Ok(())
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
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

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.services.client_count()
    }

    /// Returns the bind address.
    pub fn bind_addr(&self) -> SocketAddr {
        self.settings.bind_addr
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedicated_server_creation() {
        let world = World::new();
        let server = DedicatedServer::with_world(world);

        assert_eq!(server.current_tick(), 0);
        assert_eq!(server.client_count(), 0);
    }

    #[test]
    fn dedicated_server_settings() {
        let world = World::new();
        let settings = ServerSettings {
            bind_addr: "192.168.1.1:5000".parse().unwrap(),
            ..Default::default()
        };
        let server = DedicatedServer::new(world, settings);

        assert_eq!(
            server.bind_addr(),
            "192.168.1.1:5000".parse::<SocketAddr>().unwrap()
        );
    }

    #[cfg(feature = "listen-server")]
    #[test]
    fn listen_server_creation() {
        let world = World::new();
        let game = ListenServerGame::with_world(world);

        assert_eq!(game.current_tick(), 0);
        assert_eq!(game.remote_client_count(), 0);
    }

    #[cfg(feature = "listen-server")]
    #[test]
    fn listen_server_has_both_services() {
        let world = World::new();
        let game = ListenServerGame::with_world(world);

        // Has host services for rendering
        assert_eq!(game.host_services().belt_cache_count(), 0);

        // Has server services for remote clients
        assert_eq!(game.server_services().client_count(), 0);
    }
}
