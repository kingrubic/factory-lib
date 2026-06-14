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
use factory_types::DroneNetworkId;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;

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
    /// scheduler-worker hand-off to skip a no-op scheduler job on
    /// network-free servers (byte-identical: an all-empty result
    /// normalizes to `pending_outputs = None` at the barrier anyway).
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

    /// Bins each of the three message vectors by `network_id` in one
    /// stable pass, so the per-network scheduler loop reads its own bin
    /// in O(log networks) instead of rescanning all three vectors per
    /// network (the old O(networks × messages) filter — GH #161).
    /// Consumes `self`: the messages are MOVED into the bins, not
    /// cloned. See [`BinnedPending`] for the load-bearing
    /// order-preservation contract.
    pub(crate) fn bin_by_network(self) -> BinnedPending {
        // Destructure so adding a field forces this binning to be
        // revisited.
        let Self {
            capacity,
            demand_requests,
            dispatch_failures,
        } = self;
        let mut binned = BinnedPending::default();
        for u in capacity {
            binned.capacity.entry(u.network_id).or_default().push(u);
        }
        for r in demand_requests {
            binned
                .demand_requests
                .entry(r.network_id)
                .or_default()
                .push(r);
        }
        for f in dispatch_failures {
            binned
                .dispatch_failures
                .entry(f.network_id)
                .or_default()
                .push(f);
        }
        binned
    }
}

/// [`CollectedPending`] re-binned by `network_id` for the per-network
/// scheduler loop, built by [`CollectedPending::bin_by_network`].
///
/// **Within-bin order is load-bearing.** Each bin preserves the
/// messages' original `CollectedPending` order — a stable partition (one
/// forward pass with `push`; the `BTreeMap` only orders the keys, never
/// the values within a key). The scheduler's `find_supplier` tie-breaks
/// by iteration order and `decrement_capacity` mutates between
/// iterations, so the within-network message order is
/// lockstep-significant: the bins reproduce exactly what the old
/// per-network `filter(|m| m.network_id == id).cloned().collect()`
/// yielded, keeping the drone parity goldens byte-identical.
#[derive(Default)]
pub(crate) struct BinnedPending {
    capacity: BTreeMap<DroneNetworkId, Vec<CapacityUpdate>>,
    demand_requests: BTreeMap<DroneNetworkId, Vec<DemandRequest>>,
    dispatch_failures: BTreeMap<DroneNetworkId, Vec<DispatchFailure>>,
}

impl BinnedPending {
    /// Removes and returns `network_id`'s `(capacity, demand_requests,
    /// dispatch_failures)` bins, leaving empties for a network with no
    /// messages. Each network appears once in the scheduler loop, so a
    /// bin is taken at most once; messages whose `network_id` matches no
    /// scheduled network stay un-taken and drop with the
    /// `BinnedPending` — exactly as the old filter silently dropped a
    /// non-matching message.
    pub(crate) fn take(
        &mut self,
        network_id: DroneNetworkId,
    ) -> (
        Vec<CapacityUpdate>,
        Vec<DemandRequest>,
        Vec<DispatchFailure>,
    ) {
        (
            self.capacity.remove(&network_id).unwrap_or_default(),
            self.demand_requests.remove(&network_id).unwrap_or_default(),
            self.dispatch_failures
                .remove(&network_id)
                .unwrap_or_default(),
        )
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
/// `docs/claude/drone-subsystem.md` §5). Every field is a scheduler
/// per-target-segment OUTPUT — the scheduler's inputs (the collected
/// segment messages) are consumed by the pass and not echoed.
/// In client-mirror drivers
/// (`SpatialSim::is_client_mirror`) the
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
/// rkyv-derived because the pipelined scheduler's
/// decided-but-not-yet-enqueued outputs persist across a save as
/// `SpatialSnapshot.pending_scheduler_outputs` (every field is a wire
/// type that already derives `Archive`).
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct NetworkOutputs {
    /// Self-contained cancel ops from networks to route to originating
    /// segments. Sourced from both the scheduler's
    /// age-based `expire_old_demands` and from mutation-driven cleanup
    /// (e.g. station removal — see
    /// [`crate::network::DroneNetwork::cleanup_for_removed_station`]).
    pub demand_expirations: CancelBatch,
    /// Broadcast-per-flight payloads — the single source of truth for
    /// per-flight side-effects. The server enqueues
    /// per-segment events from each entry locally via
    /// `SpatialSim::enqueue_flight_events`; clients receive the same
    /// payload on the wire and apply through the same entry-point.
    pub flights: Vec<FlightInfo>,
}

impl NetworkOutputs {
    /// `true` iff every field is empty — equal to `Self::default()`.
    ///
    /// The pipeline barrier normalizes an all-empty decided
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
            demand_expirations,
            flights,
        } = self;
        demand_expirations.is_empty() && flights.is_empty()
    }
}
