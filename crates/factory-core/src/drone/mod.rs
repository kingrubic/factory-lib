//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are world-level entities that exchange items
//! via drones within networks.
//!
//! # Key Components
//!
//! - [`Station`](station) - Logistics stations with storage slots and drone fleets
//! - [`Flight`](flight) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](network) - Network-scoped supply/demand matching
//! - [`Scheduling`](scheduling) - Trip scheduling algorithms
//! - [`Messages`](messages) - IPC message types for queue-based communication
//! - [`Cache`](cache) - Supplier capacity cache for segment-local demand resolution
//!
//! # Design
//!
//! - Stations are world-level entities bound to segments for belt integration
//! - Hybrid pull/push scheduling: demanders pull first, suppliers push as fallback
//! - Distance-based matching: closest station is preferred
//! - Opportunistic backhaul: drones check for return cargo at destination

pub mod cache;
pub mod flight;
pub mod messages;
pub mod network;
pub mod queues;
pub mod scheduling;
pub mod station;

pub use cache::{CachedCapacity, SupplierCache};
pub use flight::{DroneFlightState, FlightArrays};
pub use messages::{
    CapacityUpdate, CargoDelivery, DroneReturn, LogisticsRequest, LogisticsResponse,
    RejectionReason,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use scheduling::{
    process_arrived_flights, process_return_arrivals, schedule_trips_for_network,
};
pub use station::{
    SegmentStationArrays, SlotMode, StationArrays, StationSlotConfig, StationSlotState,
};
