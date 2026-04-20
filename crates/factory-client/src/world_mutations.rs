//! World-scoped wire-submission sub-view.
//!
//! [`WorldMutationClient`] is the Phase 7 unified submission surface for
//! both wire-mutation families (segment [`MutationRequest`] and world-scoped
//! [`PowerTopologyRequest`]). Reached via
//! [`NetworkedClient::world_mutations`](crate::NetworkedClient::world_mutations).
//! Borrows the pending/next-id bookkeeping from the client subsystem so
//! both families share a unified `request_id` space.
//!
//! # Scope note (Phase 7, partial Bundle D)
//!
//! The plan's Option B target shape is `client.world_mut(id)?.mutations()`.
//! Reaching that form requires threading the pending/next-id borrows into
//! [`ClientWorldMut`]; Phase 7's first landing exposes the same facade
//! via a sibling top-level entry point on [`NetworkedClient`] instead.
//! The `ClientWorldMut::mutations()` shape is a Phase 7 follow-up.
//!
//! The legacy universe-scoped [`crate::MutationClient`] (via
//! `NetworkedClient::mutations()`) is retained for back-compat until
//! callers migrate; it will be deleted in a Phase 7 follow-up alongside
//! the `ClientWorldMut::mutations()` shape.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::Universe;
use factory_protocol::mutation::{CommitMode, MutationOp, MutationRequest, MutationScheduled};
use factory_protocol::power_topology::{
    PowerTopologyOp, PowerTopologyRequest, PowerTopologyScheduled,
};
use factory_types::{SegmentId, Ticks, WorldId};

use crate::ClientOutput;

/// Errors produced by [`WorldMutationClient`] during local-side request
/// preparation (before the request hits the wire).
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// World-scoped wire-submission facade.
///
/// Holds direct field borrows from the [`crate::ClientSubsystem`] so the
/// rest of the client stays usable. See module docs for the Phase 7
/// exposure path (`NetworkedClient::world_mutations(id)`).
pub struct WorldMutationClient<'a> {
    world_id: WorldId,
    universe: &'a Universe,
    pending: &'a mut HashMap<u64, Ticks>,
    next_request_id: &'a mut u64,
    scheduled_mutations: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
    scheduled_power_topology: &'a BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
}

impl<'a> WorldMutationClient<'a> {
    pub(crate) fn new(
        world_id: WorldId,
        universe: &'a Universe,
        pending: &'a mut HashMap<u64, Ticks>,
        next_request_id: &'a mut u64,
        scheduled_mutations: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
        scheduled_power_topology: &'a BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    ) -> Self {
        Self {
            world_id,
            universe,
            pending,
            next_request_id,
            scheduled_mutations,
            scheduled_power_topology,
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
    pub fn request_segment(
        &mut self,
        segment: SegmentId,
        operations: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
        commit_mode: CommitMode,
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

        let request_id = *self.next_request_id;
        *self.next_request_id += 1;
        self.pending
            .insert(request_id, self.universe.current_tick());

        let request = MutationRequest {
            request_id,
            segment_id: segment,
            operations,
            operation_metadata: metadata,
            commit_mode,
        };
        Ok((request_id, vec![ClientOutput::SendMutationRequest(request)]))
    }

    /// Submits a world-scoped [`PowerTopologyRequest`] to the server.
    ///
    /// World-scope validation of individual ops happens server-side via
    /// the underlying [`factory_core::world::WorldMut`] calls; cross-world
    /// refs are rejected with `PowerNodeError::CrossWorldConnection` /
    /// `EntityCrossWorld` on apply.
    pub fn request_power_topology(
        &mut self,
        ops: Vec<PowerTopologyOp>,
        op_metadata: Vec<Option<Vec<u8>>>,
        commit_mode: CommitMode,
    ) -> (u64, Vec<ClientOutput>) {
        let request_id = *self.next_request_id;
        *self.next_request_id += 1;
        self.pending
            .insert(request_id, self.universe.current_tick());

        let request = PowerTopologyRequest {
            request_id,
            world_id: self.world_id,
            ops,
            op_metadata,
            commit_mode,
        };
        (
            request_id,
            vec![ClientOutput::SendPowerTopologyRequest(request)],
        )
    }

    /// Total pending request count (both families share the `u64` id space).
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Segment-scoped mutations scheduled but not yet applied.
    pub fn scheduled_segment_count(&self) -> usize {
        self.scheduled_mutations.values().map(|v| v.len()).sum()
    }

    /// Power-topology requests scheduled but not yet applied.
    pub fn scheduled_power_topology_count(&self) -> usize {
        self.scheduled_power_topology
            .values()
            .map(|v| v.len())
            .sum()
    }
}
