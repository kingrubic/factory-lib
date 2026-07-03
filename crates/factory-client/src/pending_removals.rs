//! Queryable view of in-flight removal operations.
//!
//! The twin of [`crate::pending_constructions`] for the other half of
//! structural editing: `SegmentOp::Remove*` ops captured at submit time so
//! the local client can render a "being torn down" affordance (grey-out,
//! removal animation, "cancel teardown" button) for entities that haven't
//! yet been authoritatively removed. Like its sibling it is purely a query
//! interface — the embedder reads [`PendingRemovals::iter`] each frame and
//! decides what to draw; the registry itself does not render.
//!
//! # Lifecycle
//!
//! 1. **Submit** — `WorldMutator::request_segment` walks the submitted ops;
//!    each `Remove*` produces a [`PendingRemoval`] captured at submit time
//!    (not on the `SegmentMutationScheduled` broadcast) so the affordance
//!    appears instantly. `handle` is `None` until the broadcast lands.
//! 2. **Schedule** — `SegmentMutationScheduled` broadcast carries the
//!    server-allocated [`ScheduledMutationHandle`].
//!    [`PendingRemovals::rebind_to_handle`] binds it onto every entry
//!    sharing the broadcast's `request_id`.
//! 3. **Apply** — `AppliedSegmentMutation` ends the removal lifecycle. The
//!    drop is **handle-matched** (`drop_by_handle(applied.handle)`), never
//!    `request_id` alone: `request_id` is client-local, so a broadcast from
//!    another originator routinely shares our entry's id — matching the
//!    globally-unique handle drops only the removals we originated. On
//!    success the entity is gone from the cache (the renderer stops drawing
//!    it automatically); on per-op failure the entry simply disappears (the
//!    entity stays).
//! 4. **Reject / cancel** — drop the entry; the entity reverts to normal.
//! 5. **Resync** — cleared wholesale, then the per-world bundle re-pushes
//!    every `Remove*` op whose origin is this client (same as
//!    [`crate::pending_constructions`]).
//!
//! # Determinism contract
//!
//! Pending-removal state never feeds the deterministic sim — it is
//! render-only, scoped to the originator's local client. The lockstep
//! `state_hash` cross-check still must pass with this registry active.

use std::collections::BTreeMap;

use factory_core::world::{
    BeltIdRef, FactoryIdRef, FluidNodeIdRef, FluidTankIdRef, PassiveFluidSourceIdRef, RouterIdRef,
    SlotBankIdRef, StorageIdRef,
};
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::SegmentOp;
use factory_types::SegmentId;

use crate::overlay::RequestKey;

/// Which entity an in-flight `SegmentOp::Remove*` targets. Captured at
/// submit time (the wire ref the player submitted) so the embedder can
/// identify the entity to render as being torn down without keeping a
/// parallel "what did I just submit" cache.
#[derive(Debug, Clone, Copy)]
pub enum RemovalSpec {
    Factory(FactoryIdRef),
    Storage(StorageIdRef),
    Router(RouterIdRef),
    SlotBank(SlotBankIdRef),
    Belt(BeltIdRef),
    FluidNode(FluidNodeIdRef),
    Tank(FluidTankIdRef),
    PassiveFluidSource(PassiveFluidSourceIdRef),
}

impl RemovalSpec {
    /// Static name of the variant — for tracing without pulling the
    /// payload into the log line.
    fn variant_name(&self) -> &'static str {
        match self {
            Self::Factory(_) => "Factory",
            Self::Storage(_) => "Storage",
            Self::Router(_) => "Router",
            Self::SlotBank(_) => "SlotBank",
            Self::Belt(_) => "Belt",
            Self::FluidNode(_) => "FluidNode",
            Self::Tank(_) => "Tank",
            Self::PassiveFluidSource(_) => "PassiveFluidSource",
        }
    }

    /// Build a spec from a wire op. Returns `None` for non-`Remove*`
    /// variants — callers filter the batch by matching on the result.
    pub fn from_op(op: &SegmentOp) -> Option<Self> {
        match op {
            SegmentOp::RemoveFactory { factory, .. } => Some(Self::Factory(*factory)),
            SegmentOp::RemoveStorage { storage, .. } => Some(Self::Storage(*storage)),
            SegmentOp::RemoveRouter { router, .. } => Some(Self::Router(*router)),
            SegmentOp::RemoveSlotBank { bank, .. } => Some(Self::SlotBank(*bank)),
            SegmentOp::RemoveBelt { belt } => Some(Self::Belt(*belt)),
            SegmentOp::RemoveFluidNode { node } => Some(Self::FluidNode(*node)),
            SegmentOp::RemoveTank { tank } => Some(Self::Tank(*tank)),
            SegmentOp::RemovePassiveFluidSource { source } => {
                Some(Self::PassiveFluidSource(*source))
            }
            _ => None,
        }
    }
}

/// A single in-flight removal op, queryable via [`PendingRemovals::iter`].
#[derive(Debug, Clone)]
pub struct PendingRemoval {
    /// Composite identity (`request_id` + `op_index`).
    pub key: RequestKey,
    /// Segment the op targets — copied from the request.
    pub segment_id: SegmentId,
    /// Which entity is being removed (the submitted wire ref).
    pub spec: RemovalSpec,
    /// Server-allocated handle once the `SegmentMutationScheduled`
    /// broadcast lands. `None` during the submit → broadcast window.
    pub handle: Option<ScheduledMutationHandle>,
}

/// Registry of in-flight removal ops. Populated at submit time; drained
/// on apply / reject / cancel; cleared and repopulated on snapshot
/// rehydration. Sibling to [`crate::pending_constructions::PendingConstructions`].
#[derive(Debug, Clone, Default)]
pub struct PendingRemovals {
    entries: BTreeMap<RequestKey, PendingRemoval>,
}

impl PendingRemovals {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of in-flight entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` if no entries are tracked.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate every pending entry in submission order. Embedders call
    /// this each frame to rebuild their teardown-affordance render set.
    pub fn iter(&self) -> impl Iterator<Item = &PendingRemoval> + '_ {
        self.entries.values()
    }

    /// Look up a single entry by `(request_id, op_index)`.
    pub fn get(&self, key: RequestKey) -> Option<&PendingRemoval> {
        self.entries.get(&key)
    }

    /// Push a new pending entry; the `key` field becomes the lookup key.
    pub fn push(&mut self, entry: PendingRemoval) {
        tracing::trace!(
            request_id = entry.key.request_id,
            op_index = entry.key.op_index,
            kind = entry.spec.variant_name(),
            segment = ?entry.segment_id,
            "PendingRemovals::push",
        );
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
        let mut bound = 0usize;
        for entry in self.entries.range_mut(lo..=hi) {
            entry.1.handle = Some(handle);
            bound += 1;
        }
        if bound > 0 {
            tracing::trace!(
                request_id,
                ?handle,
                bound,
                "PendingRemovals::rebind_to_handle"
            );
        }
    }

    /// Drop every entry sharing `request_id`. Used by the reject path
    /// (keyed by `request_id`).
    pub fn drop_request(&mut self, request_id: u64) -> Vec<PendingRemoval> {
        let lo = RequestKey {
            request_id,
            op_index: 0,
        };
        let hi = RequestKey {
            request_id,
            op_index: u32::MAX,
        };
        let keys: Vec<RequestKey> = self.entries.range(lo..=hi).map(|(k, _)| *k).collect();
        let dropped: Vec<PendingRemoval> = keys
            .into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect();
        if !dropped.is_empty() {
            tracing::trace!(
                request_id,
                count = dropped.len(),
                "PendingRemovals::drop_request"
            );
        }
        dropped
    }

    /// Drop every entry whose handle matches `handle`. Used by the apply
    /// (handle-matched, cross-client-collision-safe) and `Cancelled`
    /// paths, both keyed by the server-allocated handle.
    pub fn drop_by_handle(&mut self, handle: ScheduledMutationHandle) -> Vec<PendingRemoval> {
        let keys: Vec<RequestKey> = self
            .entries
            .iter()
            .filter_map(|(k, v)| (v.handle == Some(handle)).then_some(*k))
            .collect();
        let dropped: Vec<PendingRemoval> = keys
            .into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect();
        if !dropped.is_empty() {
            tracing::trace!(
                ?handle,
                count = dropped.len(),
                "PendingRemovals::drop_by_handle"
            );
        }
        dropped
    }

    /// Drop every entry. Used by the snapshot rehydration path before
    /// repopulating from the snapshot's `pending_segment_mutations`.
    pub fn clear(&mut self) {
        if !self.entries.is_empty() {
            tracing::trace!(count = self.entries.len(), "PendingRemovals::clear");
        }
        self.entries.clear();
    }

    /// Drop every entry whose `segment_id` is in `segments`. Used by
    /// per-world resync paths to invalidate just the affected world's
    /// pending removals.
    pub fn drop_for_segments(
        &mut self,
        segments: &std::collections::BTreeSet<SegmentId>,
    ) -> Vec<PendingRemoval> {
        if segments.is_empty() {
            return Vec::new();
        }
        let keys: Vec<RequestKey> = self
            .entries
            .iter()
            .filter(|(_, e)| segments.contains(&e.segment_id))
            .map(|(k, _)| *k)
            .collect();
        let mut dropped = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(entry) = self.entries.remove(&k) {
                dropped.push(entry);
            }
        }
        if !dropped.is_empty() {
            tracing::trace!(count = dropped.len(), "PendingRemovals::drop_for_segments");
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FactoryGeneration, FactoryId};

    fn key(request_id: u64, op_index: u32) -> RequestKey {
        RequestKey {
            request_id,
            op_index,
        }
    }

    fn entry(request_id: u64, op_index: u32) -> PendingRemoval {
        PendingRemoval {
            key: key(request_id, op_index),
            segment_id: SegmentId::new(0, 0),
            spec: RemovalSpec::Factory(FactoryIdRef::External {
                id: FactoryId(0),
                generation: FactoryGeneration::ZERO,
            }),
            handle: None,
        }
    }

    #[test]
    fn from_op_filters_non_remove_variants() {
        let add = SegmentOp::AddFluidNode;
        assert!(RemovalSpec::from_op(&add).is_none());
        let remove = SegmentOp::RemoveFactory {
            factory: FactoryIdRef::External {
                id: FactoryId(3),
                generation: FactoryGeneration::ZERO,
            },
            cascade: true,
        };
        assert!(matches!(
            RemovalSpec::from_op(&remove),
            Some(RemovalSpec::Factory(_))
        ));
    }

    #[test]
    fn drop_by_handle_removes_only_bound_entries() {
        let mut reg = PendingRemovals::new();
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
    fn drop_request_and_clear() {
        let mut reg = PendingRemovals::new();
        reg.push(entry(0, 0));
        reg.push(entry(0, 1));
        reg.push(entry(1, 0));
        assert_eq!(reg.drop_request(0).len(), 2);
        assert_eq!(reg.len(), 1);
        reg.clear();
        assert!(reg.is_empty());
    }
}
