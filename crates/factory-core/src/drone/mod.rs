//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](station::SegmentStationArrays) - Segment-local station storage
//! - [`Flight`](flight) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](network) - Network-scoped supply/demand matching
//! - [`Messages`](messages) - IPC message types for queue-based communication
//! - [`Cache`](cache) - Supplier capacity cache for segment-local demand resolution
//! - [`DroneQueues`](queues::DroneQueues) - Queue-based IPC between segments and networks
//!
//! # Design
//!
//! - Stations are segment-local for parallel execution
//! - Network-controlled dispatch: network decides who dispatches drones
//! - PULL-first, PUSH-fallback: demanders use their drones first, then push-enabled suppliers
//! - Queue-based IPC decouples segments from drone networks
//! - Distance-based matching: closest supplier is preferred

pub mod cache;
pub mod flight;
pub mod messages;
pub mod network;
pub mod queues;
pub mod station;
pub mod transport;

// Scheduling module - contains test helpers for the scheduling algorithm.
// Production code uses network-controlled scheduling via DroneNetwork::schedule_trips.
pub(crate) mod scheduling;

pub use cache::{CachedCapacity, SupplierCache};
pub use flight::{DroneFlightState, FlightArrays};
pub use messages::{
    CapacityUpdate, CargoDelivery, DemandRequest, DispatchFailure, DispatchFailureReason,
    DispatchNotification, DroneReturn,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use station::{
    DroneModeConfig, SegmentStationArrays, SlotMode, StationSlotConfig, StationSlotState,
};
pub use transport::{TripCost, TripParams};
