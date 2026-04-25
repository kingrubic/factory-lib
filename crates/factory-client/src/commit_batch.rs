//! Disjoint commit payload produced by the sim-advance phase.
//!
//! [`CommitBatch`] carries everything the render caches need to learn about a
//! tick — per-segment [`CommitResult`]s and per-world power-topology applies —
//! so that [`crate::NetworkedClient::tick_sim`] can advance the simulation
//! (`&mut Universe` only) without touching [`crate::ClientServices`], and a
//! subsequent [`crate::NetworkedClient::apply_commits`] can sync caches under
//! `&Universe + &mut ClientServices` instead.
//!
//! See `docs/claude/api-guide.md` for the three-phase split overview.

use factory_core::world::mutation::CommitResult;
use factory_types::{FactoryRef, SegmentId, WorldId};

/// Commits collected from one Phase 1 (sim advance) pass.
///
/// Consumed by Phase 2 ([`crate::NetworkedClient::apply_commits`]) to update
/// the render caches.
#[derive(Debug, Clone, Default)]
pub struct CommitBatch {
    /// Per-segment mutation commits, in the order they were applied.
    pub segment_commits: Vec<(SegmentId, CommitResult)>,
    /// Per-world power-topology applies. The `Vec<FactoryRef>` lists factories
    /// whose network membership changed and therefore need cache resync.
    pub power_topology_commits: Vec<(WorldId, Vec<FactoryRef>)>,
}

impl CommitBatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true when no segment or power-topology commits were collected.
    pub fn is_empty(&self) -> bool {
        self.segment_commits.is_empty() && self.power_topology_commits.is_empty()
    }
}

/// Return value from `tick_sim` on `NetworkedClient` / `ListenHost`.
///
/// `O` is `ClientOutput` for [`crate::NetworkedClient::tick_sim`] (wire events
/// for the transport) and `LocalClientEvent` for `factory_host::ListenHost`
/// (events for the embedding game engine).
#[derive(Debug)]
pub struct SimTickResult<O> {
    pub commits: CommitBatch,
    pub outputs: Vec<O>,
}
