//! World-scoped wire-submission sub-view.
//!
//! [`WorldMutationClient`] is the unified submission surface for both
//! wire-mutation families (segment [`MutationRequest`] and world-scoped
//! [`PowerTopologyRequest`]). Reached via
//! [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
//! Holds disjoint reborrows of the pending/next-id bookkeeping from the
//! client subsystem so both families share a unified `request_id` space.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::{Universe, validate_power_topology_ops};
use factory_protocol::mutation::{IdMappings, MutationOp, MutationRequest, MutationScheduled};
use factory_protocol::power_topology::{
    PowerTopologyErrorKind, PowerTopologyOp, PowerTopologyRequest, PowerTopologyScheduled,
};
use factory_protocol::{CancelScheduledMutation, ScheduledMutationHandle};
use factory_types::{SegmentId, Ticks, WorldId};

use crate::ClientOutput;

/// Per-subsystem request tracking shared by every wire family.
///
/// Owned by [`crate::ClientSubsystem`] and reborrowed through
/// [`crate::ClientWorldMut`] / [`WorldMutationClient`] so adding a new wire
/// family (e.g. fluid-topology, drone-topology) grows this struct and its
/// accessors instead of widening every downstream facade's lifetime-bound
/// borrow list.
#[derive(Default)]
pub(crate) struct ClientRequestBookkeeping {
    /// Requests awaiting server acknowledgement (`request_id → sent_at_tick`).
    /// Shared across all wire families — the `u64` id space is unified so
    /// collisions are impossible.
    pub pending: HashMap<u64, Ticks>,
    /// Next request id to assign (monotonically increasing).
    pub next_request_id: u64,
    /// Segment mutations scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_mutations: BTreeMap<Ticks, Vec<MutationScheduled>>,
    /// Power-topology requests scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_power_topology: BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    /// `request_id → server-allocated handle` map, populated on
    /// [`MutationScheduled`] / [`PowerTopologyScheduled`] broadcast
    /// receipt. Used by [`WorldMutationClient::cancel`] to look up the
    /// handle for a cancellation by `request_id`. Entries are removed
    /// when the corresponding scheduled entry transitions out of the
    /// local queue (apply / cancel), keeping the map tightly bounded.
    pub request_to_handle: HashMap<u64, ScheduledMutationHandle>,
    /// Mirrors the terminal `Applied { mappings }` slice of the server's
    /// handle index — populated at local apply time (in
    /// [`crate::mutation_pump::apply_scheduled_mutations_impl`]) from the
    /// builder's `CommitResult`. Read by the
    /// [`factory_protocol::resolver`] pre-pass that runs before every
    /// wire-batch apply, letting a networked client resolve
    /// `PendingInScheduled` refs without the server broadcasting
    /// already-resolved ops. The `Path A` lockstep contract: each
    /// participant applies the same ops in the same order from the same
    /// state, so each participant's mirror converges by construction.
    pub handle_mappings: HashMap<ScheduledMutationHandle, IdMappings>,
    /// Apply tick per entry in [`handle_mappings`], used by the GC
    /// sweep in `tick_local` to drop stale entries once `current_tick`
    /// moves past the liveness window (see
    /// [`factory_protocol::LIVENESS_TIMEOUT_TICKS`]). Stored alongside
    /// rather than on `IdMappings` so the wire-format type stays
    /// untouched.
    pub handle_mapping_apply_ticks: HashMap<ScheduledMutationHandle, Ticks>,
}

/// Ack for a submission that made it to the wire. Carries the
/// client-local `request_id` (for matching future `AppliedMutation` /
/// `MutationRejected`) and the outputs to dispatch on the transport.
///
/// The server-allocated handle is not known at submit time — it arrives
/// later via the [`MutationScheduled`] broadcast. Callers that need the
/// handle (e.g. to reference a pending entity in a follow-up batch via
/// [`factory_core::world::FactoryIdRef::PendingInScheduled`], or to
/// cancel) observe the broadcast through the normal client-output
/// stream. Cancel is by `request_id`; see [`WorldMutationClient::cancel`].
#[derive(Debug, Clone)]
pub struct SubmissionAck {
    pub request_id: u64,
    pub outputs: Vec<ClientOutput>,
}

/// Errors produced by [`WorldMutationClient::cancel`] when the local
/// state already says the cancel can't succeed. Network-level
/// "you don't own this handle" rejections are silently dropped server-
/// side per Phase 9a's policy; this enum only models conditions the
/// client can detect locally.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelError {
    /// No submission carries this `request_id`. Either it was never
    /// submitted, has already drained past `apply_at_tick`, or was
    /// previously cancelled.
    UnknownRequestId { request_id: u64 },
    /// The submission is known (its `request_id` is still in
    /// `pending`) but the `MutationScheduled` broadcast carrying the
    /// server-allocated handle hasn't arrived yet. Callers can retry
    /// after one transport RTT or drop the cancel if the user's intent
    /// no longer applies.
    NotYetScheduled { request_id: u64 },
}

/// Errors produced by [`WorldMutationClient`] during local-side request
/// preparation (before the request hits the wire).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum WorldMutationError {
    /// `segment` is known to the universe but belongs to a different
    /// world than this submission surface.
    CrossWorldSegment {
        segment: SegmentId,
        facade_world: WorldId,
        segment_world: WorldId,
    },
    /// `segment` is not known to the universe at all.
    SegmentNotFound { segment: SegmentId },
    /// A power-topology op failed the local validator before reaching
    /// the wire. `op_index` is the position in the submitted `ops`;
    /// `kind` is the exact server-side failure shape, so client code
    /// can pattern-match without touching the wire response.
    InvalidPowerTopology {
        op_index: u32,
        kind: PowerTopologyErrorKind,
    },
}

/// World-scoped wire-submission facade.
///
/// Holds a reborrow of the client's [`ClientRequestBookkeeping`] so the
/// rest of the client stays usable. Reached via
/// [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
pub struct WorldMutationClient<'a> {
    world_id: WorldId,
    universe: &'a Universe,
    requests: &'a mut ClientRequestBookkeeping,
}

impl<'a> WorldMutationClient<'a> {
    pub(crate) fn new(
        world_id: WorldId,
        universe: &'a Universe,
        requests: &'a mut ClientRequestBookkeeping,
    ) -> Self {
        Self {
            world_id,
            universe,
            requests,
        }
    }

    /// Returns the world this submission surface is scoped to.
    pub fn world_id(&self) -> WorldId {
        self.world_id
    }

    /// Submits a segment-scoped [`MutationRequest`] to the server.
    ///
    /// Validates `segment ∈ self.world_id` locally before enqueueing
    /// the wire request; a cross-world segment is rejected as
    /// [`WorldMutationError::CrossWorldSegment`] without hitting the wire.
    /// Returns the assigned `request_id` + the outputs to send on the
    /// transport.
    ///
    /// Commit semantics are best-effort: server applies every op that
    /// survives validation at apply time; per-op failures surface in
    /// `AppliedMutation::operation_failures`.
    pub fn request_segment(
        &mut self,
        segment: SegmentId,
        operations: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        match self.universe.world_for_segment(segment) {
            None => return Err(WorldMutationError::SegmentNotFound { segment }),
            Some(w) if w != self.world_id => {
                return Err(WorldMutationError::CrossWorldSegment {
                    segment,
                    facade_world: self.world_id,
                    segment_world: w,
                });
            }
            Some(_) => {}
        }

        let request_id = self.requests.next_request_id;
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        let request = MutationRequest {
            request_id,
            segment_id: segment,
            operations,
            operation_metadata: metadata,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendMutationRequest(request)],
        })
    }

    /// Submits a world-scoped [`PowerTopologyRequest`] to the server.
    ///
    /// Runs the local validator before enqueueing so obvious errors
    /// (cross-world refs, unresolved pending-in-batch, stale
    /// generations, unknown entities) never hit the wire. Commit
    /// semantics are best-effort: per-op failures at apply time surface
    /// in `AppliedPowerTopology::op_failures`.
    pub fn request_power_topology(
        &mut self,
        ops: Vec<PowerTopologyOp>,
        op_metadata: Vec<Option<Vec<u8>>>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        // World existence is guaranteed by `ClientWorldMut` construction,
        // but we re-check through `universe.world()` so the early-validator
        // path is self-contained.
        let Some(world_ref) = self.universe.world(self.world_id) else {
            return Err(WorldMutationError::InvalidPowerTopology {
                op_index: 0,
                kind: PowerTopologyErrorKind::WorldNotFound {
                    world_id: self.world_id,
                },
            });
        };
        if let Err((op_index, kind)) = validate_power_topology_ops(&world_ref, &ops) {
            return Err(WorldMutationError::InvalidPowerTopology { op_index, kind });
        }

        let request_id = self.requests.next_request_id;
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        let request = PowerTopologyRequest {
            request_id,
            world_id: self.world_id,
            ops,
            op_metadata,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendPowerTopologyRequest(request)],
        })
    }

    /// Withdraw a previously-submitted mutation by `request_id`.
    ///
    /// The client doesn't know the server-allocated handle at submit
    /// time — it's learned from the [`MutationScheduled`] /
    /// [`PowerTopologyScheduled`] broadcast. This method resolves the
    /// `request_id` to that handle via the client's
    /// `request_to_handle` bookkeeping and emits the wire envelope.
    ///
    /// Returns the [`ClientOutput`] stream to dispatch on the transport
    /// (a single `SendCancelScheduledMutation` envelope). This method
    /// does **not** mutate the client's local scheduled queues — the
    /// authoritative teardown happens when the server's broadcast
    /// `MutationCancelled` arrives back through
    /// [`crate::ClientInput::ReceiveMutationCancelled`], which is
    /// already handled idempotently. Doing a local optimistic clear
    /// here would force a compensation path on server-side rejection
    /// (e.g. the cancel raced the apply); waiting on the broadcast is
    /// simpler and observable.
    ///
    /// Errors:
    /// - [`CancelError::UnknownRequestId`] when `request_id` isn't
    ///   tracked at all.
    /// - [`CancelError::NotYetScheduled`] when the submission is still
    ///   awaiting the `MutationScheduled` broadcast that carries the
    ///   handle.
    pub fn cancel(&mut self, request_id: u64) -> Result<Vec<ClientOutput>, CancelError> {
        if let Some(&handle) = self.requests.request_to_handle.get(&request_id) {
            return Ok(vec![ClientOutput::SendCancelScheduledMutation(
                CancelScheduledMutation { handle },
            )]);
        }
        if self.requests.pending.contains_key(&request_id) {
            return Err(CancelError::NotYetScheduled { request_id });
        }
        Err(CancelError::UnknownRequestId { request_id })
    }

    /// Total pending request count (both families share the `u64` id space).
    pub fn pending_count(&self) -> usize {
        self.requests.pending.len()
    }

    /// Segment-scoped mutations scheduled but not yet applied.
    pub fn scheduled_segment_count(&self) -> usize {
        self.requests
            .scheduled_mutations
            .values()
            .map(|v| v.len())
            .sum()
    }

    /// Power-topology requests scheduled but not yet applied.
    pub fn scheduled_power_topology_count(&self) -> usize {
        self.requests
            .scheduled_power_topology
            .values()
            .map(|v| v.len())
            .sum()
    }
}
