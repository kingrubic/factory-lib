//! `factory-spatial` — the external spatial/drone subsystem driver for
//! factory-lib (factory-spatial Step 5c-ii, P-CRATE).
//!
//! `factory-core` is a **closed deterministic sim**; the drone/spatial
//! subsystem layers **on top** of it via [`SpatialSim`], observing core
//! outputs through `factory-core`'s public API, running its own
//! deterministic sim, and pushing effects back through the public
//! mutation/ingest API. There is **no** `factory-core → factory-spatial`
//! Cargo edge (the compile-time proof of the closed core; the only
//! NORMAL edge is `factory-spatial → factory-core`).
//!
//! The drone subsystem modules + the `SpatialSim` driver were populated
//! by the 5c-ii crate cut (`git mv` from `factory-core`; see
//! `~/.claude/plans/step5c-design-woolly-zebra.md` §4). The generic
//! two-lane effect seam (`factory_core::drone::effect::*`) + the core
//! port endpoint (`SegmentPortState`, `SegmentStationArrays`,
//! `StationConfig`, …) stay in `factory-core`; `SpatialSim` names them
//! via `factory_core::drone::*` (spatial→core, allowed).

#![forbid(unsafe_code)]

pub mod cache;
pub mod composition;
pub mod drone_coord;
pub mod flight;
pub mod mutation;
pub mod network;
pub mod observable_join;
pub mod queues;
pub mod segment_spatial_state;
pub mod segment_station_spatial_index;
pub mod sim;
pub mod spatial_snapshot;
pub mod transport;
pub mod transport_cost;

pub use cache::{CachedCapacity, SupplierCache};
pub use composition::{Addon, CompositionDriver};
pub use drone_coord::{CollectedPending, NetworkOutputs};
pub use flight::{
    DroneFlightState, FlightArrays, FlightCleanupDisposition, FlightCleanupEntry, FlightRequest,
    ObservedFlightState,
};
pub use network::DroneNetwork;
pub use observable_join::PortSupplyJoined;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use segment_spatial_state::SegmentSpatialState;
pub use segment_station_spatial_index::SegmentStationSpatialIndex;
pub use sim::{ActiveFlight, FlightStatus, SpatialSim};
pub use spatial_snapshot::{SaveBlob, SpatialSnapshot, SpatialUniverseContext, SpatialWorldBundle};
pub use transport::TransportDistance;
pub use transport_cost::{TransportCostConfig, TransportCostConfigRegistry, TripCost};
