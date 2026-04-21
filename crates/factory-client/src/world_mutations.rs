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
use factory_protocol::mutation::{MutationOp, MutationRequest, MutationScheduled};
use factory_protocol::power_topology::{
    PowerTopologyErrorKind, PowerTopologyOp, PowerTopologyRequest, PowerTopologyScheduled,
};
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
    ) -> Result<(u64, Vec<ClientOutput>), WorldMutationError> {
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
        Ok((request_id, vec![ClientOutput::SendMutationRequest(request)]))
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
    ) -> Result<(u64, Vec<ClientOutput>), WorldMutationError> {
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
        Ok((
            request_id,
            vec![ClientOutput::SendPowerTopologyRequest(request)],
        ))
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
