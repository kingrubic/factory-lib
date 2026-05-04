//! Queryable view of in-flight construction operations.
//!
//! Captures `MutationOp::Add*` ops at submit time so the local client
//! can render placeholders for entities that haven't yet been
//! authoritatively created. The registry is purely a query interface:
//! the embedder reads [`PendingConstructions::iter`] each frame and
//! decides what to draw (ghosts, hover tooltips, build-cost panels,
//! cancel buttons, etc.). The registry itself does not render.
//!
//! # Lifecycle
//!
//! 1. **Submit** — `WorldMutationClient::request_segment` walks the
//!    submitted ops; each `Add*` produces a [`PendingConstruction`]
//!    pushed via [`PendingConstructions::push`]. Captured at submit
//!    time (not on `MutationScheduled` broadcast) so the placeholder
//!    appears instantly instead of after the ~1 RTT to the server and
//!    back. `handle` is `None` until the broadcast lands.
//! 2. **Schedule** — `MutationScheduled` broadcast carries the server-
//!    allocated [`ScheduledMutationHandle`].
//!    [`PendingConstructions::rebind_to_handle`] populates `handle` on
//!    every entry sharing the broadcast's `request_id`.
//! 3. **Apply** — `AppliedMutation` (whether the op succeeded or its
//!    apply failed) means the construction lifecycle is over. Drop
//!    the entry. The real entity, on success, is in the cache;
//!    embedder rendering picks it up automatically.
//! 4. **Reject / cancel** — drop the entry.
//! 5. **Snapshot rehydration** — clear and repopulate from the
//!    snapshot's `pending_mutations` filtered to the originator's
//!    own scheduled mutations, so a mid-construction reconnect still
//!    renders correctly.
//!
//! # Why no real-id resolution
//!
//! Cross-batch entity references go on the wire as
//! `FactoryIdRef::PendingInScheduled { handle, op_index }` — opaque to
//! the embedder, resolved at apply time by the server's pre-apply
//! resolver. For rendering, the embedder's render loop iterates the
//! entity cache; once the apply lands, the new entity appears in the
//! cache with its real id automatically. Stop drawing the ghost (it's
//! gone from the query), and the cache iteration draws the real
//! entity in the same coords. No flicker, no kind_position →
//! real-id resolution required from this layer.
//!
//! # Determinism contract
//!
//! Pending-construction state never feeds the deterministic sim — it
//! is render-only state, scoped to the originator's local client. The
//! lockstep `state_hash` cross-check still must pass with this
//! registry active.

use std::collections::BTreeMap;

use factory_core::world::{
    FactorySpec, FluidNodeIdRef, PendingEdgeSpec, RouterSpec, StationSpec, StorageSpec,
};
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::MutationOp;
use factory_types::{FluidRate, FluidVolume, SegmentId};

use crate::overlay::RequestKey;

/// Owned spec data for an in-flight `MutationOp::Add*`. Captured at
/// submit time so the embedder can render the placeholder without
/// maintaining a parallel "what did I just submit" cache.
#[derive(Debug, Clone)]
pub enum ConstructionSpec {
    Factory(FactorySpec),
    Storage(StorageSpec),
    Router(RouterSpec),
    Station(StationSpec),
    Belt(PendingEdgeSpec),
    Tank {
        node: FluidNodeIdRef,
        capacity: FluidVolume,
    },
    FluidNode,
    PassiveFluidSource {
        rate: FluidRate,
    },
}

impl ConstructionSpec {
    /// Bare kind tag — useful for embedders that key rendering on kind
    /// without unpacking the full spec.
    pub fn kind(&self) -> ConstructionKind {
        match self {
            Self::Factory(_) => ConstructionKind::Factory,
            Self::Storage(_) => ConstructionKind::Storage,
            Self::Router(_) => ConstructionKind::Router,
            Self::Station(_) => ConstructionKind::Station,
            Self::Belt(_) => ConstructionKind::Belt,
            Self::Tank { .. } => ConstructionKind::Tank,
            Self::FluidNode => ConstructionKind::FluidNode,
            Self::PassiveFluidSource { .. } => ConstructionKind::PassiveFluidSource,
        }
    }

    /// Build a spec from a wire op. Returns `None` for non-`Add*`
    /// variants — callers filter the batch by matching on the result.
    pub fn from_op(op: &MutationOp) -> Option<Self> {
        match op {
            MutationOp::AddFactory { spec } => Some(Self::Factory(spec.clone())),
            MutationOp::AddStorage { spec } => Some(Self::Storage(spec.clone())),
            MutationOp::AddRouter { spec } => Some(Self::Router(spec.clone())),
            MutationOp::AddStation { spec } => Some(Self::Station(spec.clone())),
            MutationOp::AddEdge { spec } => Some(Self::Belt(spec.clone())),
            MutationOp::AddFluidNode => Some(Self::FluidNode),
            MutationOp::AddTank { node, capacity } => Some(Self::Tank {
                node: *node,
                capacity: *capacity,
            }),
            MutationOp::AddPassiveFluidSource { rate } => {
                Some(Self::PassiveFluidSource { rate: *rate })
            }
            _ => None,
        }
    }
}

/// Tag for the kind of construction a [`PendingConstruction`] entry
/// represents. Matches the cardinality of [`ConstructionSpec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConstructionKind {
    Factory,
    Storage,
    Router,
    Station,
    Belt,
    Tank,
    FluidNode,
    PassiveFluidSource,
}

/// A single in-flight construction op, queryable via
/// [`PendingConstructions::iter`].
#[derive(Debug, Clone)]
pub struct PendingConstruction {
    /// Composite identity. `request_id` is the local client's
    /// per-submission counter; `op_index` is the position within the
    /// submission's `Vec<MutationOp>`.
    pub key: RequestKey,
    /// Segment the op targets — copied from the request. Useful for
    /// per-segment filtering by the embedder.
    pub segment_id: SegmentId,
    /// Spec captured at submit time. Owned (cloned from the wire op)
    /// so the registry stays valid after the wire request leaves.
    pub spec: ConstructionSpec,
    /// Server-allocated handle once the corresponding
    /// `MutationScheduled` broadcast lands. `None` during the
    /// submit → broadcast window (~1 RTT).
    pub handle: Option<ScheduledMutationHandle>,
}

/// Registry of in-flight construction ops. Populated at submit time;
/// drained on apply / reject / cancel; cleared and repopulated on
/// snapshot rehydration.
#[derive(Debug, Clone, Default)]
pub struct PendingConstructions {
    entries: BTreeMap<RequestKey, PendingConstruction>,
}

impl PendingConstructions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of in-flight entries. Primarily for tests / diagnostics.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` if no entries are tracked.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate every pending entry in submission order
    /// (`(request_id, op_index)` lex-sort via [`BTreeMap`]). Embedders
    /// call this each frame to rebuild their placeholder render set.
    pub fn iter(&self) -> impl Iterator<Item = &PendingConstruction> + '_ {
        self.entries.values()
    }

    /// Look up a single entry by `(request_id, op_index)`.
    pub fn get(&self, key: RequestKey) -> Option<&PendingConstruction> {
        self.entries.get(&key)
    }

    /// Push a new pending entry. Caller is responsible for keying:
    /// the `key` field on `entry` becomes the lookup key. Overwrites
    /// silently if the key collides — collisions shouldn't happen in
    /// practice (request_ids are monotonic per client, op_indexes
    /// are unique per request).
    pub fn push(&mut self, entry: PendingConstruction) {
        self.entries.insert(entry.key, entry);
    }

    /// Bind the server-allocated handle to every entry sharing
    /// `request_id`. No-op if no entries match.
    pub fn rebind_to_handle(&mut self, request_id: u64, handle: ScheduledMutationHandle) {
        let lo = RequestKey {
            request_id,
            op_index: 0,
        };
        let hi = RequestKey {
            request_id,
            op_index: u32::MAX,
        };
        for entry in self.entries.range_mut(lo..=hi) {
            entry.1.handle = Some(handle);
        }
    }

    /// Drop every entry sharing `request_id`. Returns the removed
    /// entries for callers that want to inspect what was torn down
    /// (e.g. tests).
    pub fn drop_request(&mut self, request_id: u64) -> Vec<PendingConstruction> {
        let lo = RequestKey {
            request_id,
            op_index: 0,
        };
        let hi = RequestKey {
            request_id,
            op_index: u32::MAX,
        };
        let keys: Vec<RequestKey> = self.entries.range(lo..=hi).map(|(k, _)| *k).collect();
        keys.into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect()
    }

    /// Drop every entry whose handle matches `handle`. Used by the
    /// `MutationCancelled` lifecycle path, which keys by the server-
    /// allocated handle. O(n) scan — acceptable for the typical
    /// in-flight count (1-10).
    pub fn drop_by_handle(&mut self, handle: ScheduledMutationHandle) -> Vec<PendingConstruction> {
        let keys: Vec<RequestKey> = self
            .entries
            .iter()
            .filter_map(|(k, v)| (v.handle == Some(handle)).then_some(*k))
            .collect();
        keys.into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect()
    }

    /// Drop every entry. Used by the snapshot rehydration path before
    /// repopulating from the snapshot's `pending_mutations`.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::SlotLimitConfigId;

    fn key(request_id: u64, op_index: u32) -> RequestKey {
        RequestKey {
            request_id,
            op_index,
        }
    }

    fn entry(request_id: u64, op_index: u32) -> PendingConstruction {
        PendingConstruction {
            key: key(request_id, op_index),
            segment_id: SegmentId::new(0, 0),
            spec: ConstructionSpec::Storage(StorageSpec::new(100, SlotLimitConfigId::NONE)),
            handle: None,
        }
    }

    #[test]
    fn push_and_get() {
        let mut reg = PendingConstructions::new();
        reg.push(entry(0, 0));
        assert!(reg.get(key(0, 0)).is_some());
        assert_eq!(reg.len(), 1);
    }

    #[test]
    fn rebind_to_handle_sets_handle_on_all_matching_entries() {
        let mut reg = PendingConstructions::new();
        reg.push(entry(0, 0));
        reg.push(entry(0, 1));
        reg.push(entry(1, 0));
        let handle = ScheduledMutationHandle::new(1, 1);
        reg.rebind_to_handle(0, handle);
        assert_eq!(reg.get(key(0, 0)).unwrap().handle, Some(handle));
        assert_eq!(reg.get(key(0, 1)).unwrap().handle, Some(handle));
        assert_eq!(reg.get(key(1, 0)).unwrap().handle, None);
    }

    #[test]
    fn drop_request_removes_all_matching() {
        let mut reg = PendingConstructions::new();
        reg.push(entry(0, 0));
        reg.push(entry(0, 1));
        reg.push(entry(1, 0));
        let dropped = reg.drop_request(0);
        assert_eq!(dropped.len(), 2);
        assert_eq!(reg.len(), 1);
        assert!(reg.get(key(1, 0)).is_some());
    }

    #[test]
    fn drop_by_handle_removes_only_bound_entries() {
        let mut reg = PendingConstructions::new();
        let h1 = ScheduledMutationHandle::new(1, 1);
        let h2 = ScheduledMutationHandle::new(1, 2);
        reg.push(entry(0, 0));
        reg.push(entry(1, 0));
        reg.rebind_to_handle(0, h1);
        reg.rebind_to_handle(1, h2);
        let dropped = reg.drop_by_handle(h1);
        assert_eq!(dropped.len(), 1);
        assert_eq!(reg.len(), 1);
        assert!(reg.get(key(1, 0)).is_some());
    }

    #[test]
    fn from_op_filters_non_add_variants() {
        let recipe_op = MutationOp::ClearFactoryRecipe {
            factory: factory_core::world::FactoryIdRef::External {
                id: factory_types::FactoryId(0),
                generation: 0,
            },
        };
        assert!(ConstructionSpec::from_op(&recipe_op).is_none());

        let add_op = MutationOp::AddStorage {
            spec: StorageSpec::new(100, SlotLimitConfigId::NONE),
        };
        assert!(matches!(
            ConstructionSpec::from_op(&add_op),
            Some(ConstructionSpec::Storage(_))
        ));
    }
}
