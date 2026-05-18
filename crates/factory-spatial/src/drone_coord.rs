//! Drone logistics coordination carrier structs.
//!
//! factory-spatial Step 5c-ii: the scheduler-IPC methods
//! (`collect_pending_from_segments` / `run_drone_networks_with_pending`
//! / `sync_drone_queues`) relocated to `impl SpatialSim`
//! (`crate::sim`). Only the two transient carrier structs
//! [`CollectedPending`] + [`NetworkOutputs`] live here — moved
//! verbatim from `factory_core::world::drone_coord`. `NetworkOutputs`
//! is the in-core transient the `SpatialSim` driver owns and the
//! embedder fans out to clients; it never names the wire envelopes.

use crate::network::CancelBatch;
use factory_spatial_types::{CapacityUpdate, DemandRequest, DispatchFailure, FlightInfo};

/// Pending messages collected from segments before parallel execution.
///
/// Pre-extracting these allows the segment phase and drone network phase
/// to run concurrently without contending on segment access.
pub struct CollectedPending {
    pub capacity: Vec<CapacityUpdate>,
    pub demand_requests: Vec<DemandRequest>,
    pub dispatch_failures: Vec<DispatchFailure>,
}

/// Collected outputs from drone network processing.
///
/// Used to defer pushing messages to segments until the sync barrier,
/// enabling lock-free double-buffered queue design.
///
/// Returned by [`SpatialSim::tick`](crate::sim::SpatialSim::tick) so
/// server-mode embedders can capture
/// the per-tick drone outputs for per-client wire fan-out (see
/// `docs/claude/drone-subsystem.md` §5). The `pending_*` input fields
/// echo back the drained segment messages for diagnostics; the
/// remaining fields hold the scheduler's per-target-segment outputs.
/// In client-mirror drivers (`SpatialSim::is_client_mirror`) the
/// scheduler does not run and every segment-targeted output Vec
/// returns empty; the segment-side pre-phase still drains incoming
/// queues and the post-phase still produces outgoing capacity /
/// demand requests.
///
/// Mutation-driven cleanup (e.g. station removal) populates
/// `demand_expirations` via
/// `SpatialSim::pending_drone_demand_expirations` — drained at the
/// end of `SpatialSim::tick` so the wire-emit phase ships them
/// alongside the scheduler-produced expirations.
#[derive(Default, Clone)]
pub struct NetworkOutputs {
    /// Pending capacity updates collected from segments (for network processing).
    pub pending_capacity: Vec<CapacityUpdate>,
    /// Pending demand requests collected from segments.
    pub pending_demand_requests: Vec<DemandRequest>,
    /// Pending dispatch failures from segments.
    pub pending_dispatch_failures: Vec<DispatchFailure>,
    /// Self-contained cancel ops from networks to route to originating
    /// segments (factory-spatial Step 5b — was
    /// `DemandExpiredBatch`). Sourced from both the scheduler's
    /// age-based `expire_old_demands` and from mutation-driven cleanup
    /// (e.g. station removal — see
    /// [`crate::network::DroneNetwork::cleanup_for_removed_station`]).
    pub demand_expirations: CancelBatch,
    /// Broadcast-per-flight payloads — the single source of truth for
    /// per-flight side-effects post-Phase-1.6E. The server enqueues
    /// per-segment events from each entry locally via
    /// `Universe::enqueue_flight_events`; clients receive the same
    /// payload on the wire and apply through the same entry-point.
    pub flights: Vec<FlightInfo>,
}
