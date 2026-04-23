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
    /// Server-assigned [`ScheduledMutationHandle`] prefix. Populated by
    /// [`crate::NetworkedClient::set_handle_prefix`] when the transport
    /// relays the welcome message (or directly by the listen-host
    /// bootstrap). `None` until assigned — in that case, submissions
    /// ride the `MutationRequest.handle = None` fallback and the server
    /// allocates a server-origin-range handle (which the client does not
    /// learn until the broadcast round-trip).
    pub handle_prefix: Option<u32>,
    /// Per-session monotonic counter for composing
    /// [`ScheduledMutationHandle`]s as `(handle_prefix << 32) | seq`.
    /// Starts at 0; panics on `u32` overflow.
    pub next_handle_seq: u32,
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

impl ClientRequestBookkeeping {
    /// Composes the next client-origin [`ScheduledMutationHandle`] if a
    /// `handle_prefix` has been assigned; otherwise returns `None` and the
    /// caller must fall through to the `MutationRequest.handle = None`
    /// server-allocation path.
    pub fn allocate_client_handle(&mut self) -> Option<ScheduledMutationHandle> {
        let prefix = self.handle_prefix?;
        let seq = self.next_handle_seq;
        self.next_handle_seq = self
            .next_handle_seq
            .checked_add(1)
            .expect("client handle seq u32 counter overflow");
        Some(ScheduledMutationHandle::new(prefix, seq))
    }
}

/// Ack for a submission that made it to the wire. Carries the
/// client-local `request_id` (for matching future `AppliedMutation` /
/// `MutationRejected`), the `ScheduledMutationHandle` assigned to the
/// submission, and the outputs to dispatch on the transport.
///
/// The handle is usable **immediately** as a cross-batch reference in a
/// subsequent submission (`FactoryIdRef::PendingInScheduled { handle,
/// op_index }` and siblings) — the server resolves cross-batch refs at
/// apply time against its own handle index, which the client doesn't
/// need to mirror.
///
/// For [`WorldMutationClient::cancel`], the handle is only usable
/// **after** the client has processed the matching
/// `ReceiveMutationScheduled` broadcast: `cancel()` looks up handles in
/// the locally-mirrored `scheduled_mutations` / `scheduled_power_topology`
/// queues populated from inbound broadcasts, and returns
/// [`CancelError::UnknownHandle`] for handles the broadcast hasn't
/// populated yet. In a healthy transport this window is one server tick.
#[derive(Debug, Clone)]
pub struct SubmissionAck {
    pub request_id: u64,
    /// The submission's handle. `Some` iff the client had a
    /// server-assigned `handle_prefix` at submit time; `None` on the
    /// pre-welcome / offline / standalone fallback path where the server
    /// allocates a server-origin-range handle that only reaches the
    /// client via the subsequent `MutationScheduled` broadcast.
    pub handle: Option<ScheduledMutationHandle>,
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
    /// The handle isn't in any locally-tracked scheduled queue. Either
    /// it never existed, was already cancelled by a broadcast we already
    /// processed, or has already drained past `apply_at_tick`. Sending
    /// the wire cancel anyway would race the server's own `NotFound`
    /// behavior; reject fast at the client instead.
    UnknownHandle { handle: ScheduledMutationHandle },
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
        let handle = self.requests.allocate_client_handle();

        let request = MutationRequest {
            request_id,
            handle,
            segment_id: segment,
            operations,
            operation_metadata: metadata,
        };
        Ok(SubmissionAck {
            request_id,
            handle,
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
        let handle = self.requests.allocate_client_handle();

        let request = PowerTopologyRequest {
            request_id,
            handle,
            world_id: self.world_id,
            ops,
            op_metadata,
        };
        Ok(SubmissionAck {
            request_id,
            handle,
            outputs: vec![ClientOutput::SendPowerTopologyRequest(request)],
        })
    }

    /// Withdraw a previously-scheduled mutation by handle.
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
    /// - [`CancelError::UnknownHandle`] when `handle` isn't in either
    ///   locally-tracked scheduled queue.
    pub fn cancel(
        &mut self,
        handle: ScheduledMutationHandle,
    ) -> Result<Vec<ClientOutput>, CancelError> {
        let known_segment = self
            .requests
            .scheduled_mutations
            .values()
            .any(|v| v.iter().any(|m| m.handle == handle));
        let known_power = self
            .requests
            .scheduled_power_topology
            .values()
            .any(|v| v.iter().any(|r| r.handle == handle));
        if !known_segment && !known_power {
            return Err(CancelError::UnknownHandle { handle });
        }
        Ok(vec![ClientOutput::SendCancelScheduledMutation(
            CancelScheduledMutation { handle },
        )])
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
