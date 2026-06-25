//! Queryable view of in-flight construction operations.
//!
//! Captures `SegmentOp::Add*` ops at submit time so the local client
//! can render placeholders for entities that haven't yet been
//! authoritatively created. The registry is purely a query interface:
//! the embedder reads [`PendingConstructions::iter`] each frame and
//! decides what to draw (ghosts, hover tooltips, build-cost panels,
//! cancel buttons, etc.). The registry itself does not render.
//!
//! # Lifecycle
//!
//! 1. **Submit** — `WorldMutator::request_segment` walks the
//!    submitted ops; each `Add*` produces a [`PendingConstruction`]
//!    pushed via [`PendingConstructions::push`]. Captured at submit
//!    time (not on `SegmentMutationScheduled` broadcast) so the placeholder
//!    appears instantly instead of after the ~1 RTT to the server and
//!    back. `handle` is `None` until the broadcast lands.
//! 2. **Schedule** — `SegmentMutationScheduled` broadcast carries the server-
//!    allocated [`ScheduledMutationHandle`].
//!    [`PendingConstructions::rebind_to_handle`] populates `handle` on
//!    every entry sharing the broadcast's `request_id`.
//! 3. **Apply** — `AppliedSegmentMutation` (whether the op succeeded or its
//!    apply failed) means the construction lifecycle is over. Drop
//!    the entry. The real entity, on success, is in the cache;
//!    embedder rendering picks it up automatically.
//! 4. **Reject / cancel** — drop the entry.
//! 5. **Resync** — cleared, then rehydrated from the bundle: the
//!    full-resync context apply wholesale-clears the registry, the
//!    per-world bundle apply drops the affected world's entries
//!    ([`PendingConstructions::drop_for_segments`]), and the bundle's
//!    install loop re-pushes every `Add*` op from
//!    `pending_segment_mutations` whose origin is this client
//!    (`apply_world_snapshot_bundle_immediate_inner`), with `handle`
//!    bound directly from the reshipped entry. The submit → scheduled
//!    window (~1 RTT) is the one preview class a resync still loses:
//!    requests the server hasn't scheduled yet are absent from the
//!    bundle, and the later `SegmentMutationScheduled` broadcast only
//!    rebinds handles — it does not re-create entries.
//!
//! # Detecting removals (edge-triggered notifications)
//!
//! The registry is poll-only: there is no event log emitted by the
//! registry itself. Embedders that want to fire one-shot transitions
//! ("ghost X was just torn down") consume the existing
//! [`crate::ClientOutput`] stream, which is already edge-triggered
//! at the **batch grain** that matches the registry's lifecycle:
//!
//! - [`crate::ClientOutput::SegmentMutationApplied`] →
//!   drop every entry whose bound `handle` field matches `applied.handle`
//!   (handle-matched, **not** `request_id`: `request_id` is client-local,
//!   so a broadcast from another originator routinely shares ours — only
//!   the globally-unique handle identifies our entry. The handle is bound
//!   by apply time, since schedule precedes apply).
//! - [`crate::ClientOutput::SegmentMutationRejected { request_id, .. }`] →
//!   drop every entry with that `request_id` (a reject can land before the
//!   schedule broadcast binds a handle).
//! - [`crate::ClientOutput::Cancelled { handle, .. }`] →
//!   drop every entry whose `handle` field matches.
//! - [`crate::ClientOutput::Ready`] following a
//!   [`crate::ClientOutput::RequestResync`] → wipe everything.
//!
//! Because each output addresses a *batch* (request_id / handle), per-
//! frame work is `O(outputs) × O(matches per request_id)` — typically
//! 1-5 ghosts per submission — not `O(N)` lookups across every tracked
//! entry. So per-handle polling is unnecessary; consume the
//! `ClientOutput` stream and apply removals to your render set there.
//!
//! A registry-side event log (`drain_events()` returning per-removal
//! events) is intentionally **not** provided — it would duplicate the
//! `ClientOutput` stream's information. Reconsider only if a concrete
//! consumer reports the bookkeeping is awkward.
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
//!
//! # Tracing
//!
//! Every state transition (push / rebind / drop / clear) emits a
//! `tracing::trace!` event. Enable with
//! `RUST_LOG=factory_client::pending_constructions=trace` to get the
//! full lifecycle timeline for debugging stuck-ghost / missed-apply
//! scenarios.

use std::collections::BTreeMap;

use factory_core::world::{
    FactorySpec, FluidNodeIdRef, PendingEdgeSpec, RouterSpec, StationSpec, StorageSpec,
};
use factory_protocol::ScheduledMutationHandle;
use factory_protocol::mutation::SegmentOp;
use factory_types::{FluidRate, FluidVolume, SegmentId};

use crate::overlay::RequestKey;

/// Owned spec data for an in-flight `SegmentOp::Add*`. Captured at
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
    /// Static name of the variant — used by tracing without pulling
    /// the full payload into the log line. Match-on-spec is the
    /// preferred way to dispatch on kind in production code; this is
    /// for diagnostics.
    fn variant_name(&self) -> &'static str {
        match self {
            Self::Factory(_) => "Factory",
            Self::Storage(_) => "Storage",
            Self::Router(_) => "Router",
            Self::Station(_) => "Station",
            Self::Belt(_) => "Belt",
            Self::Tank { .. } => "Tank",
            Self::FluidNode => "FluidNode",
            Self::PassiveFluidSource { .. } => "PassiveFluidSource",
        }
    }

    /// Build a spec from a wire op. Returns `None` for non-`Add*`
    /// variants — callers filter the batch by matching on the result.
    pub fn from_op(op: &SegmentOp) -> Option<Self> {
        match op {
            SegmentOp::AddFactory { spec } => Some(Self::Factory(spec.clone())),
            SegmentOp::AddStorage { spec } => Some(Self::Storage(spec.clone())),
            SegmentOp::AddRouter { spec } => Some(Self::Router(spec.clone())),
            SegmentOp::AddStation { spec } => Some(Self::Station(spec.clone())),
            SegmentOp::AddEdge { spec } => Some(Self::Belt(spec.clone())),
            SegmentOp::AddFluidNode => Some(Self::FluidNode),
            SegmentOp::AddTank { node, capacity } => Some(Self::Tank {
                node: *node,
                capacity: *capacity,
            }),
            SegmentOp::AddPassiveFluidSource { rate } => {
                Some(Self::PassiveFluidSource { rate: *rate })
            }
            _ => None,
        }
    }
}

/// A single in-flight construction op, queryable via
/// [`PendingConstructions::iter`].
#[derive(Debug, Clone)]
pub struct PendingConstruction {
    /// Composite identity. `request_id` is the local client's
    /// per-submission counter; `op_index` is the position within the
    /// submission's `Vec<SegmentOp>`.
    pub key: RequestKey,
    /// Segment the op targets — copied from the request. Useful for
    /// per-segment filtering by the embedder.
    pub segment_id: SegmentId,
    /// Spec captured at submit time. Owned (cloned from the wire op)
    /// so the registry stays valid after the wire request leaves.
    pub spec: ConstructionSpec,
    /// Server-allocated handle once the corresponding
    /// `SegmentMutationScheduled` broadcast lands. `None` during the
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
        tracing::trace!(
            request_id = entry.key.request_id,
            op_index = entry.key.op_index,
            kind = entry.spec.variant_name(),
            segment = ?entry.segment_id,
            "PendingConstructions::push",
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
                "PendingConstructions::rebind_to_handle",
            );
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
        let dropped: Vec<PendingConstruction> = keys
            .into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect();
        if !dropped.is_empty() {
            tracing::trace!(
                request_id,
                count = dropped.len(),
                "PendingConstructions::drop_request",
            );
        }
        dropped
    }

    /// Drop every entry whose handle matches `handle`. Used by the
    /// `Cancelled` lifecycle path, which keys by the server-
    /// allocated handle. O(n) scan — acceptable for the typical
    /// in-flight count (1-10).
    pub fn drop_by_handle(&mut self, handle: ScheduledMutationHandle) -> Vec<PendingConstruction> {
        let keys: Vec<RequestKey> = self
            .entries
            .iter()
            .filter_map(|(k, v)| (v.handle == Some(handle)).then_some(*k))
            .collect();
        let dropped: Vec<PendingConstruction> = keys
            .into_iter()
            .filter_map(|k| self.entries.remove(&k))
            .collect();
        if !dropped.is_empty() {
            tracing::trace!(
                ?handle,
                count = dropped.len(),
                "PendingConstructions::drop_by_handle",
            );
        }
        dropped
    }

    /// Drop every entry. Used by the snapshot rehydration path before
    /// repopulating from the snapshot's `pending_segment_mutations`.
    pub fn clear(&mut self) {
        if !self.entries.is_empty() {
            tracing::trace!(count = self.entries.len(), "PendingConstructions::clear",);
        }
        self.entries.clear();
    }

    /// Drop every entry whose `segment_id` is in `segments`. Used by
    /// per-world resync paths (per-world snapshot REPLACE, world
    /// removal) to invalidate just the affected world's pending
    /// constructions without disturbing entries for other still-live
    /// worlds. Returns the dropped entries in submission order.
    pub fn drop_for_segments(
        &mut self,
        segments: &std::collections::BTreeSet<SegmentId>,
    ) -> Vec<PendingConstruction> {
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
            tracing::trace!(
                count = dropped.len(),
                "PendingConstructions::drop_for_segments",
            );
        }
        dropped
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
        entry_for_segment(request_id, op_index, SegmentId::new(0, 0))
    }

    fn entry_for_segment(
        request_id: u64,
        op_index: u32,
        segment_id: SegmentId,
    ) -> PendingConstruction {
        PendingConstruction {
            key: key(request_id, op_index),
            segment_id,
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
    fn drop_for_segments_removes_only_matching_segments() {
        let seg_a = SegmentId::new(0, 0);
        let seg_b = SegmentId::new(1, 0);
        let seg_c = SegmentId::new(2, 0);
        let mut reg = PendingConstructions::new();
        reg.push(entry_for_segment(0, 0, seg_a));
        reg.push(entry_for_segment(0, 1, seg_b));
        reg.push(entry_for_segment(1, 0, seg_c));

        let affected: std::collections::BTreeSet<SegmentId> = [seg_a, seg_b].into_iter().collect();
        let dropped = reg.drop_for_segments(&affected);

        assert_eq!(dropped.len(), 2, "two entries match seg_a/seg_b");
        assert_eq!(reg.len(), 1, "seg_c entry survives");
        assert!(reg.get(key(1, 0)).is_some());
    }

    #[test]
    fn drop_for_segments_empty_set_is_noop() {
        let mut reg = PendingConstructions::new();
        reg.push(entry(0, 0));
        let dropped = reg.drop_for_segments(&std::collections::BTreeSet::new());
        assert!(dropped.is_empty());
        assert_eq!(reg.len(), 1);
    }

    #[test]
    fn from_op_filters_non_add_variants() {
        let recipe_op = SegmentOp::ClearFactoryRecipe {
            factory: factory_core::world::FactoryIdRef::External {
                id: factory_types::FactoryId(0),
                generation: factory_types::FactoryGeneration::ZERO,
            },
        };
        assert!(ConstructionSpec::from_op(&recipe_op).is_none());

        let add_op = SegmentOp::AddStorage {
            spec: StorageSpec::new(100, SlotLimitConfigId::NONE),
        };
        assert!(matches!(
            ConstructionSpec::from_op(&add_op),
            Some(ConstructionSpec::Storage(_))
        ));
    }
}
