//! Network protocol messages for factory-lib client/server communication.
//!
//! This crate defines the wire format for minimal-sync lockstep simulation:
//! - Server runs full World simulation authoritatively
//! - Clients run local simulation of their assigned segment graph
//! - Server only sends what clients can't compute locally
//!
//! Uses rkyv for zero-copy deserialization.

use factory_types::{
    FlightId, GlobalStationId, ItemType, PowerNetworkId, SegmentId, StationId, StationSlotId, Ticks,
};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// Server -> Client Messages
// =============================================================================

/// Per-tick synchronization message from server to client.
///
/// Contains only data the client cannot compute locally:
/// - Power satisfaction for shared networks (networks spanning multiple clients)
/// - Cross-segment drone flights entering the client's segment graph
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerTick {
    /// Current simulation tick.
    pub tick: Ticks,
    /// Power satisfaction ratios for shared networks (network_id, satisfaction_scaled).
    /// Satisfaction is scaled by POWER_SCALE (1 << 16) for fixed-point precision.
    /// Only includes networks that span multiple client segment graphs.
    pub shared_power_satisfactions: Vec<(PowerNetworkId, u64)>,
    /// Cross-segment drone flights that will interact with client's segments.
    /// Only includes flights originating from other clients' segments.
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,
}

/// Schedule for a drone flight crossing segment boundaries.
///
/// Sent when a drone from another client's segment will deliver to or pick up
/// from this client's segment. The client simulates the flight locally.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct DroneFlightSchedule {
    /// Unique flight identifier for tracking.
    pub flight_id: FlightId,
    /// Origin station (in another client's segment graph).
    pub origin_station: GlobalStationId,
    /// Destination station (in this client's segment graph).
    pub destination_station: GlobalStationId,
    /// Item type being transported.
    pub cargo_item: ItemType,
    /// Quantity of items being transported.
    pub cargo_count: u32,
    /// Tick when the drone arrives at destination.
    pub arrival_tick: Ticks,
    /// Tick when the drone departs (after pickup/delivery).
    pub departure_tick: Ticks,
}

/// Welcome message sent after successful connection.
///
/// Contains the client's assigned segment graph and initial state.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ServerWelcome {
    /// Segments assigned to this client (connected graph via belt edges).
    pub assigned_segments: Vec<SegmentId>,
    /// Initial state snapshots for each assigned segment.
    pub initial_states: Vec<SegmentSnapshot>,
    /// Power network configurations for networks in the client's graph.
    pub power_networks: Vec<PowerNetworkSnapshot>,
    /// Drone network configurations for networks in the client's graph.
    pub drone_networks: Vec<DroneNetworkSnapshot>,
    /// Current tick when client joins.
    pub current_tick: Ticks,
}

// =============================================================================
// Client -> Server Messages
// =============================================================================

/// Initial connection request from client.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ClientHello {
    /// Segment the client wants as their "home" segment.
    /// Server will assign all segments reachable via belt edges.
    pub requested_home_segment: SegmentId,
    /// Protocol version for compatibility checking.
    pub protocol_version: u32,
}

/// Tick acknowledgment from client.
///
/// Sent after client has processed ServerTick and completed local simulation.
/// Server waits for all client acks before advancing to next tick.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct ClientTickAck {
    /// Tick that was processed.
    pub tick: Ticks,
}

// =============================================================================
// Snapshot Types (Initial State)
// =============================================================================

/// Snapshot of a segment's state for initial sync.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SegmentSnapshot {
    /// Segment identifier.
    pub segment_id: SegmentId,
    /// Serialized segment state (using factory-core's serde format).
    /// This is the YAML representation for now, will optimize later.
    pub state_yaml: String,
}

/// Snapshot of a power network's configuration.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct PowerNetworkSnapshot {
    /// Network identifier.
    pub network_id: PowerNetworkId,
    /// Whether this network is shared (spans multiple client graphs).
    pub is_shared: bool,
    /// Current satisfaction ratio (scaled by POWER_SCALE).
    pub satisfaction: u64,
}

/// Snapshot of a drone network's configuration.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct DroneNetworkSnapshot {
    /// Network identifier.
    pub network_id: factory_types::DroneNetworkId,
    /// Stations in this network that are in the client's segment graph.
    pub local_stations: Vec<StationSnapshot>,
}

/// Snapshot of a station's state.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct StationSnapshot {
    /// Global station identifier.
    pub station_id: StationId,
    /// Segment containing this station.
    pub segment_id: SegmentId,
    /// Slot configurations and current state.
    pub slots: Vec<StationSlotSnapshot>,
    /// Number of drones available at this station.
    pub available_drones: u32,
}

/// Snapshot of a station slot's state.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct StationSlotSnapshot {
    /// Slot identifier within the station.
    pub slot_id: StationSlotId,
    /// Item type this slot handles.
    pub item_type: ItemType,
    /// Current item count in the slot.
    pub item_count: u32,
    /// Slot capacity.
    pub capacity: u32,
    /// Whether this slot supplies or demands items.
    pub is_supplier: bool,
}

// =============================================================================
// Protocol Constants
// =============================================================================

/// Current protocol version.
pub const PROTOCOL_VERSION: u32 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_tick_serialization_roundtrip() {
        let tick = ServerTick {
            tick: 100,
            shared_power_satisfactions: vec![(PowerNetworkId(0), 65536)],
            incoming_drone_flights: vec![],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&tick).unwrap();
        let archived = rkyv::access::<ArchivedServerTick, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(archived.tick, 100);
        assert_eq!(archived.shared_power_satisfactions.len(), 1);
    }

    #[test]
    fn client_hello_serialization_roundtrip() {
        let hello = ClientHello {
            requested_home_segment: SegmentId(42),
            protocol_version: PROTOCOL_VERSION,
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&hello).unwrap();
        let archived = rkyv::access::<ArchivedClientHello, rkyv::rancor::Error>(&bytes).unwrap();

        // Access the inner value of the archived SegmentId
        assert_eq!(archived.requested_home_segment.0, 42);
        assert_eq!(archived.protocol_version, PROTOCOL_VERSION);
    }
}
