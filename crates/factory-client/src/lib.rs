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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use factory_core::power::PowerNetwork;
use factory_core::world::segment::Segment;
use factory_protocol::{
    ClientHello, ClientTickAck, DroneFlightSchedule, PROTOCOL_VERSION, ServerWelcome,
};
use factory_types::{PowerNetworkId, SegmentId, Ticks};
use quinn::{ClientConfig, Connection, Endpoint};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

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

/// The factory simulation client.
///
/// Runs local simulation of assigned segments and syncs with server.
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
    /// Local segment states (owned by client for simulation).
    segments: HashMap<SegmentId, Segment>,
    /// Local power networks.
    power_networks: HashMap<PowerNetworkId, PowerNetwork>,
    /// Current simulation tick.
    current_tick: Ticks,
    /// Channel for receiving server messages.
    tick_rx: Option<mpsc::Receiver<TickData>>,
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
            segments: HashMap::new(),
            power_networks: HashMap::new(),
            current_tick: 0,
            tick_rx: None,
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
        self.current_tick
    }

    /// Returns the assigned segment IDs.
    pub fn assigned_segments(&self) -> &[SegmentId] {
        &self.assigned_segments
    }

    /// Returns a reference to a local segment.
    pub fn segment(&self, id: SegmentId) -> Option<&Segment> {
        self.segments.get(&id)
    }

    /// Returns a mutable reference to a local segment.
    pub fn segment_mut(&mut self, id: SegmentId) -> Option<&mut Segment> {
        self.segments.get_mut(&id)
    }

    /// Adds a segment to the client's local state.
    ///
    /// Call this after receiving the welcome message to populate segments.
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) {
        self.segments.insert(id, segment);
    }

    /// Adds a power network to the client's local state.
    pub fn add_power_network(&mut self, id: PowerNetworkId, network: PowerNetwork) {
        self.power_networks.insert(id, network);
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
        self.current_tick = welcome.initial_tick;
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
    /// Applies the tick data from the server and advances local segments.
    pub fn run_tick(&mut self, tick_data: &TickData) -> Result<(), ClientError> {
        // Verify tick number
        if tick_data.tick != self.current_tick + 1 {
            warn!(
                "Tick mismatch: expected {}, got {}",
                self.current_tick + 1,
                tick_data.tick
            );
        }

        // TODO: Apply power satisfactions to local networks
        // PowerNetwork doesn't currently support external satisfaction updates.
        // For shared networks, we'd need to inject the server's satisfaction value.
        let _ = &tick_data.power_satisfactions;

        // TODO: Apply incoming drone flights to local segments

        // Run local segment simulation
        // Client doesn't have local power networks, so pass empty slice
        for segment in self.segments.values_mut() {
            segment.run(&[]);
        }

        self.current_tick = tick_data.tick;
        Ok(())
    }

    /// Sends tick acknowledgment to the server.
    pub async fn send_tick_ack(&mut self) -> Result<(), ClientError> {
        let connection = self.connection.as_ref().ok_or(ClientError::NotConnected)?;

        let ack = ClientTickAck {
            tick: self.current_tick,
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

        debug!("Sent tick ack for tick {}", self.current_tick);
        Ok(())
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
