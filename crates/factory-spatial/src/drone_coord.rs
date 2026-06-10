//! Drone logistics coordination carrier structs.
//!
//! The scheduler-IPC methods (`collect_pending_from_segments` /
//! `run_drone_networks_with_pending` / `enqueue_outputs` /
//! `sync_capacity_and_swap`) live on `impl SpatialSim` (`crate::sim`).
//! Only the two transient carrier structs
//! [`CollectedPending`] + [`NetworkOutputs`] live here.
//! `NetworkOutputs` is the in-core transient the `SpatialSim` driver
//! owns and the embedder fans out to clients; it never names the wire
//! envelopes.

use crate::network::CancelBatch;
use factory_spatial_types::{CapacityUpdate, DemandRequest, DispatchFailure, FlightInfo};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Pending messages collected from segments before parallel execution.
///
/// Pre-extracting these allows the segment phase and drone network phase
/// to run concurrently without contending on segment access.
pub struct CollectedPending {
    pub capacity: Vec<CapacityUpdate>,
    pub demand_requests: Vec<DemandRequest>,
    pub dispatch_failures: Vec<DispatchFailure>,
}

impl CollectedPending {
    /// `true` iff this tick's collect drained nothing. Used by the
    /// GH #156 hand-off to skip a no-op scheduler job on network-free
    /// servers (byte-identical: an all-empty result normalizes to
    /// `pending_outputs = None` at the barrier anyway).
    pub fn is_empty(&self) -> bool {
        // Destructure so adding a field forces this check to be
        // revisited.
        let Self {
            capacity,
            demand_requests,
            dispatch_failures,
        } = self;
        capacity.is_empty() && demand_requests.is_empty() && dispatch_failures.is_empty()
    }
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
/// start of `SpatialSim`'s `pre_core` (the cleanup-merge) so the
/// wire-emit phase ships them alongside the scheduler-produced
/// expirations.
///
/// rkyv-derived (GH #156, scheduler pipeline): the
/// decided-but-not-yet-enqueued outputs persist across a save as
/// `SpatialSnapshot.pending_scheduler_outputs` (every field is a wire
/// type that already derives `Archive`).
#[derive(Default, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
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

impl NetworkOutputs {
    /// `true` iff every field is empty — equal to `Self::default()`.
    ///
    /// GH #156: the pipeline barrier normalizes an all-empty decided
    /// result to `pending_outputs = None` (the enqueue side does
    /// `take().unwrap_or_default()`, so `None` ≡ empty by
    /// construction). This keeps the serialized
    /// `SpatialSnapshot.pending_scheduler_outputs` from being a
    /// gratuitous full-blob `state_hash` divergence in the no-network
    /// case: a server with zero drone networks hashes identically to
    /// its client mirrors (which never schedule and always hold
    /// `None`). With networks present the full-blob hash diverges
    /// server↔mirror regardless (scheduler-owned `DroneNetwork` state
    /// — `current_tick`, flight rows — is serialized and only advances
    /// server-side); genuinely pending decisions are likewise
    /// intended canonical server-only state. The per-world desync
    /// checksums (`world_state_hash`) never cover any of this.
    pub fn is_empty(&self) -> bool {
        // Destructure so adding a field can't silently break the
        // `None`-normalization invariant this backs.
        let Self {
            pending_capacity,
            pending_demand_requests,
            pending_dispatch_failures,
            demand_expirations,
            flights,
        } = self;
        pending_capacity.is_empty()
            && pending_demand_requests.is_empty()
            && pending_dispatch_failures.is_empty()
            && demand_expirations.is_empty()
            && flights.is_empty()
    }
}
