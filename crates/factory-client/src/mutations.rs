//! Wire-submission facade over `NetworkedClient`'s mutation bookkeeping.
//!
//! `MutationClient` owns the three universe-wide fields backing the client's
//! outbound mutation pipeline:
//!
//! - `pending_requests`   — requests awaiting server ack
//! - `scheduled_mutations` — mutations queued for future-tick application
//! - `next_request_id`    — monotonic request ID counter
//!
//! Constructed via [`NetworkedClient::mutations`](crate::NetworkedClient::mutations);
//! the view holds direct field borrows so the rest of `NetworkedClient`
//! remains usable by other sub-views (see
//! `docs/claude/client-facades.md`).
//!
//! Note: the tick-side drain path
//! ([`crate::mutation_pump::apply_scheduled_mutations_impl`]) needs a
//! simultaneous three-way mut borrow of `Universe` + `ClientServices` +
//! `scheduled_mutations` and cannot live on this facade — it stays as a
//! free function invoked from `ClientView::tick_local`.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::Universe;
use factory_protocol::mutation::{CommitMode, MutationOp, MutationRequest, MutationScheduled};
use factory_types::{SegmentId, Ticks};

use crate::ClientOutput;

/// Wire-submission facade. See module docs.
pub struct MutationClient<'a> {
    universe: &'a Universe,
    pending: &'a mut HashMap<u64, Ticks>,
    scheduled: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
    next_request_id: &'a mut u64,
}

impl<'a> MutationClient<'a> {
    pub(crate) fn new(
        universe: &'a Universe,
        pending: &'a mut HashMap<u64, Ticks>,
        scheduled: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
        next_request_id: &'a mut u64,
    ) -> Self {
        Self {
            universe,
            pending,
            scheduled,
            next_request_id,
        }
    }

    /// Requests a mutation on a segment via the server.
    ///
    /// Returns the `request_id` assigned to this request. The request is NOT
    /// applied locally — the client waits for `ReceiveMutationScheduled`
    /// from the server. Emits `SendMutationRequest` output for the
    /// transport layer.
    ///
    /// The game frontend MAY show a ghost/placeholder visual, but that is
    /// purely cosmetic and not managed by factory-lib.
    pub fn request(
        &mut self,
        segment_id: SegmentId,
        operations: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
    ) -> (u64, Vec<ClientOutput>) {
        let request_id = *self.next_request_id;
        *self.next_request_id += 1;

        self.pending
            .insert(request_id, self.universe.current_tick());

        let request = MutationRequest {
            request_id,
            segment_id,
            operations,
            operation_metadata: metadata,
            commit_mode: CommitMode::Atomic,
        };

        (request_id, vec![ClientOutput::SendMutationRequest(request)])
    }

    /// Returns the number of pending mutation requests awaiting server
    /// response.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Returns the number of mutations scheduled for future ticks.
    pub fn scheduled_count(&self) -> usize {
        self.scheduled.values().map(|v| v.len()).sum()
    }
}
