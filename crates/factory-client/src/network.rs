//! Network connection for remote client mode.
//!
//! This module contains `NetworkConnection`, which manages the QUIC connection
//! to a remote server. It handles:
//! - Connection establishment with TLS
//! - Sending/receiving protocol messages (ClientHello, ServerTick, etc.)
//! - Background tick reception via tokio channel
//!
//! Used by remote client mode - not needed for single player.

use std::net::SocketAddr;
use std::sync::Arc;

use factory_protocol::{
    ClientHello, ClientTickAck, DroneFlightSchedule, PROTOCOL_VERSION, ServerWelcome,
};
use factory_types::{PowerNetworkId, SegmentId, Ticks};
use quinn::{ClientConfig, Connection, Endpoint};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

use crate::{ClientError, ClientSettings, ConnectionState, TickData};

/// Network connection for remote client mode.
///
/// Manages QUIC connection to server and provides async methods for
/// sending/receiving protocol messages.
pub struct NetworkConnection {
    /// Client settings (server address, TLS config).
    settings: ClientSettings,
    /// QUIC endpoint.
    endpoint: Option<Endpoint>,
    /// Active connection to server.
    connection: Option<Connection>,
    /// Connection state.
    state: ConnectionState,
    /// Channel for receiving server tick messages.
    tick_rx: Option<mpsc::Receiver<TickData>>,
}

impl NetworkConnection {
    /// Creates a new network connection with the given settings.
    pub fn new(settings: ClientSettings) -> Self {
        Self {
            settings,
            endpoint: None,
            connection: None,
            state: ConnectionState::Disconnected,
            tick_rx: None,
        }
    }

    /// Returns the current connection state.
    pub fn state(&self) -> ConnectionState {
        self.state
    }

    /// Returns whether currently connected to server.
    pub fn is_connected(&self) -> bool {
        self.state == ConnectionState::Connected
    }

    /// Returns the server address.
    pub fn server_addr(&self) -> SocketAddr {
        self.settings.server_addr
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

    /// Sends tick acknowledgment to the server.
    pub async fn send_tick_ack(&mut self, tick: Ticks) -> Result<(), ClientError> {
        let connection = self.connection.as_ref().ok_or(ClientError::NotConnected)?;

        let ack = ClientTickAck { tick };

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

        debug!("Sent tick ack for tick {}", tick);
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

impl Drop for NetworkConnection {
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// Configures the QUIC client.
fn configure_client(skip_cert_verification: bool) -> Result<ClientConfig, ClientError> {
    let mut roots = rustls::RootCertStore::empty();

    // Try to load native certs, fall back to empty store
    let cert_result = rustls_native_certs::load_native_certs();
    for cert in cert_result.certs {
        let _ = roots.add(cert);
    }

    let client_crypto = if skip_cert_verification {
        rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
            .with_no_client_auth()
    } else {
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth()
    };

    let mut client_crypto = client_crypto;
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
    fn network_connection_creation() {
        let settings = ClientSettings::default();
        let conn = NetworkConnection::new(settings);

        assert_eq!(conn.state(), ConnectionState::Disconnected);
        assert!(!conn.is_connected());
    }

    #[test]
    fn network_connection_server_addr() {
        let settings = ClientSettings {
            server_addr: "192.168.1.1:5000".parse().unwrap(),
            ..Default::default()
        };
        let conn = NetworkConnection::new(settings);

        assert_eq!(
            conn.server_addr(),
            "192.168.1.1:5000".parse::<SocketAddr>().unwrap()
        );
    }
}
