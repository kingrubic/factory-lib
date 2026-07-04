//! Fluid passive source SoA storage for Universe-level source management.
//!
//! Passive sources provide constant fluid production to networks and are
//! attached to fluid nodes. This module provides the SoA storage for source
//! data, used by Universe to track sources across all fluid networks.
//!
//! ## Slot lifecycle invariants
//!
//! `PassiveFluidSourceId` is a narrow `u16` slot index; the per-slot
//! `generations: Vec<PassiveFluidSourceGeneration>` sidecar lives inside this struct and is consulted
//! only at wire ingress via `Universe::validate_passive_fluid_source_ref`.
//! Internal `is_valid` checks are pure liveness.
//!
//! The hand-rolled `add` and the macro-emitted `remove`/`tombstone` are the
//! only sanctioned slot-lifecycle mutators. All other methods treat slot state
//! as read-only. Any new lifecycle-mutating method must touch `is_alive`,
//! `free_list`, `generations`, and every data column a reused slot must not
//! inherit from the prior occupant, in one function body. `WakeableArrays`
//! is not impl'd here, so `wake_at_tick` is not in scope.

use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{FluidNodeId, FluidRate, PassiveFluidSourceGeneration, PassiveFluidSourceId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{BTreeSet, HashSet};

/// Bespoke tombstoned SoA for passive fluid sources: narrow `u16`
/// `PassiveFluidSourceId` keys with a `PackedBitmap` liveness bitmap and
/// parallel `Vec` columns. See the module doc block for the slot lifecycle
/// invariants and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
///
/// Sources are attached to fluid nodes (not directly to networks).
/// The network ID is derived from the node's network membership.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PassiveFluidSourceArrays {
    /// Source production rates in mB/tick.
    pub(crate) rate: Vec<FluidRate>,
    /// Which fluid node each source is attached to. `FluidNodeId::NONE` = unattached.
    pub(crate) node: Vec<FluidNodeId>,
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Per-slot generation counters for stale ID detection.
    generations: Vec<PassiveFluidSourceGeneration>,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    PassiveFluidSourceArrays,
    PassiveFluidSourceId,
    narrow,
    u16,
    generation = PassiveFluidSourceGeneration,
    columns = [rate, node]
);

impl PassiveFluidSourceArrays {
    /// Creates an empty source array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new passive fluid source (unattached) and returns its ID.
    ///
    /// The source starts unattached. Use the Universe-level `attach_passive_fluid_source`
    /// to bind it to a fluid node.
    pub fn add(&mut self, rate: FluidRate) -> PassiveFluidSourceId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.rate[idx] = rate;
            self.node[idx] = FluidNodeId::NONE;
            self.dead_count -= 1;
            PassiveFluidSourceId::new(reuse_idx)
        } else {
            let idx = self.rate.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "PassiveFluidSourceId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(PassiveFluidSourceGeneration::ZERO);
            self.rate.push(rate);
            self.node.push(FluidNodeId::NONE);
            PassiveFluidSourceId::new(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Removes a source by ID.
    ///
    /// Returns the source's rate if it existed and was removed.
    pub fn remove(&mut self, id: PassiveFluidSourceId) -> Option<FluidRate> {
        if !self.is_valid(id) {
            return None;
        }
        let rate = self.rate[id.idx()];
        self.mark_removed(id);
        Some(rate)
    }

    /// Returns the rate of a source.
    pub fn rate(&self, id: PassiveFluidSourceId) -> Option<FluidRate> {
        if !self.is_valid(id) {
            return None;
        }
        Some(self.rate[id.idx()])
    }

    /// Returns the node a source is attached to, or `None` if invalid or unattached.
    pub fn node(&self, id: PassiveFluidSourceId) -> Option<FluidNodeId> {
        if !self.is_valid(id) {
            return None;
        }
        let node = self.node[id.idx()];
        if node.is_none() { None } else { Some(node) }
    }

    /// Returns the number of alive sources.
    pub fn alive_count(&self) -> usize {
        self.generations.len().saturating_sub(self.dead_count)
    }

    /// Returns total production rate for all sources attached to a given node.
    pub fn total_rate_on_node(&self, node: FluidNodeId) -> FluidRate {
        self.is_alive
            .iter_set_bits()
            .filter(|&idx| self.node[idx] == node)
            .map(|idx| self.rate[idx])
            .sum()
    }

    /// Returns total production rate for all sources attached to any of the given nodes.
    pub fn total_rate_on_nodes(&self, nodes: &HashSet<FluidNodeId>) -> FluidRate {
        self.is_alive
            .iter_set_bits()
            .filter(|&idx| nodes.contains(&self.node[idx]))
            .map(|idx| self.rate[idx])
            .sum()
    }
}

/// Error types for passive fluid source operations.
/// `#[non_exhaustive]` so adding new variants (e.g., future
/// `ShimInvariantBroken`-style internal-invariant reports) is a non-breaking
/// change for downstream `match` arms.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PassiveFluidSourceError {
    /// The source ID does not exist.
    SourceNotFound(PassiveFluidSourceId),
    /// The source is not attached to any fluid node.
    NotAttached,
    /// Segment belongs to a different world than the facade. Returned by
    /// world-scoped facade methods to distinguish cross-world from
    /// "source unknown".
    CrossWorld {
        segment: factory_types::SegmentId,
        facade_world: factory_types::WorldId,
    },
    /// A shim's post-commit extraction expected a result and the apply
    /// helper silent-skipped instead. Unreachable from direct-path
    /// callers; see `FluidNodeError::ShimInvariantBroken`.
    ShimInvariantBroken,
}

impl std::fmt::Display for PassiveFluidSourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SourceNotFound(id) => write!(f, "passive fluid source {:?} not found", id),
            Self::NotAttached => {
                write!(f, "passive fluid source is not attached to any fluid node")
            }
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
            Self::ShimInvariantBroken => write!(f, "shim post-commit invariant broken"),
        }
    }
}

impl std::error::Error for PassiveFluidSourceError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_and_query() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node = FluidNodeId(0);

        let src1 = sources.add(100);
        sources.node[src1.idx()] = node;
        let src2 = sources.add(200);
        sources.node[src2.idx()] = node;

        assert_eq!(sources.rate(src1), Some(100));
        assert_eq!(sources.rate(src2), Some(200));
        assert_eq!(sources.node(src1), Some(node));
        // Unattached source returns None for node
        assert_eq!(sources.alive_count(), 2);
    }

    #[test]
    fn test_remove() {
        let mut sources = PassiveFluidSourceArrays::new();

        let src = sources.add(100);
        assert_eq!(sources.alive_count(), 1);

        let removed = sources.remove(src);
        assert_eq!(removed, Some(100));
        assert_eq!(sources.alive_count(), 0);
        assert_eq!(sources.rate(src), None);
    }

    #[test]
    fn compact_tail_drops_trailing_dead_slots() {
        let mut sources = PassiveFluidSourceArrays::new();
        let ids: Vec<_> = (0..10).map(|i| sources.add(i)).collect();
        for id in ids.iter().skip(5) {
            sources.remove(*id);
        }
        sources.compact_tail();
        assert_eq!(sources.generations().len(), 5);
        assert_eq!(sources.dead_count(), 0);
        assert_eq!(sources.add(99).idx(), 5);
    }

    #[test]
    fn test_total_rate_on_node() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node_a = FluidNodeId(0);
        let node_b = FluidNodeId(1);

        let s1 = sources.add(100);
        sources.node[s1.idx()] = node_a;
        let s2 = sources.add(200);
        sources.node[s2.idx()] = node_a;
        let s3 = sources.add(300);
        sources.node[s3.idx()] = node_b;

        assert_eq!(sources.total_rate_on_node(node_a), 300);
        assert_eq!(sources.total_rate_on_node(node_b), 300);
    }

    #[test]
    fn test_generation_check_after_remove() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node = FluidNodeId(0);

        let src = sources.add(100);
        sources.node[src.idx()] = node;
        sources.remove(src);

        // After tombstone (not yet reused), access via the freed id is
        // liveness-rejected.
        assert_eq!(sources.rate(src), None);
        assert_eq!(sources.node(src), None);

        // Narrow ids mean the freed id and the reused id
        // compare equal, and internal `is_valid` is pure liveness. So
        // the stale id transparently reads the reused slot's data.
        // Wire-level ABA detection lives in
        // `Universe::validate_passive_fluid_source_ref` via the sidecar.
        let src2 = sources.add(999);
        sources.node[src2.idx()] = node;
        assert_eq!(src2.idx(), src.idx());
        assert_eq!(sources.generation(src2.idx()).map(u16::from), Some(1));
        assert_eq!(sources.rate(src2), Some(999));
        assert_eq!(sources.node(src2), Some(node));
    }

    #[test]
    fn test_slot_reuse() {
        let mut sources = PassiveFluidSourceArrays::new();

        let src1 = sources.add(100);
        assert_eq!(src1.idx(), 0);

        sources.remove(src1);
        let src2 = sources.add(200);

        // Should reuse slot 0
        assert_eq!(src2.idx(), 0);
        // Sidecar bumps on reuse; narrow ids compare equal but the
        // per-slot generation counter has advanced.
        assert_eq!(sources.generation(src2.idx()).map(u16::from), Some(1));
        assert_eq!(sources.rate(src2), Some(200));
        assert_eq!(sources.alive_count(), 1);
    }

    #[test]
    fn test_total_rate_on_nodes() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node_a = FluidNodeId(0);
        let node_b = FluidNodeId(1);
        let node_c = FluidNodeId(2);

        let s1 = sources.add(100);
        sources.node[s1.idx()] = node_a;
        let s2 = sources.add(200);
        sources.node[s2.idx()] = node_b;
        let s3 = sources.add(300);
        sources.node[s3.idx()] = node_c;

        let nodes: HashSet<FluidNodeId> = [node_a, node_b].into_iter().collect();
        assert_eq!(sources.total_rate_on_nodes(&nodes), 300);
    }

    /// #211 S1 — the `has_capacity` truth table against the real
    /// `SEGMENT_LOCAL_ID_CAP` boundary, including the free-list-reuse-at-cap
    /// invariant (pitfall #5: reuse must never be gated) and the guarantee that
    /// no minted id ever equals the `NONE` sentinel. `PassiveFluidSourceArrays`
    /// stands in for every tombstoned SoA container — the `has_capacity`
    /// derivation is identical across all of them.
    #[test]
    fn has_capacity_truth_table_at_cap() {
        let cap = factory_types::SEGMENT_LOCAL_ID_CAP;
        let mut arr = PassiveFluidSourceArrays::new();

        // Empty container: capacity available, nothing live.
        assert!(arr.has_capacity());
        assert_eq!(arr.alive_count(), 0);

        // Fill to exactly the cap. The cap-th mint takes index cap-1 (65_534);
        // the NONE sentinel (index 65_535) is never minted.
        for i in 0..cap {
            if i == cap - 1 {
                // Room remains right up to the final legal append.
                assert!(arr.has_capacity());
            }
            let id = arr.add((i % 1000 + 1) as u32);
            assert_ne!(id, PassiveFluidSourceId::NONE);
        }
        assert_eq!(arr.alive_count(), cap);
        // At the cap with an empty free list: no capacity.
        assert!(!arr.has_capacity());

        // Tombstone one slot → the free-list branch restores capacity even at
        // the cap (reuse is never gated).
        let freed = PassiveFluidSourceId::new(1234);
        assert!(arr.remove(freed).is_some());
        assert_eq!(arr.alive_count(), cap - 1);
        assert!(arr.has_capacity());

        // The next mint reuses the freed slot (not a fresh over-cap append, not
        // the NONE sentinel), and the container is full again.
        let reused = arr.add(1);
        assert_eq!(reused, freed);
        assert_eq!(arr.alive_count(), cap);
        assert!(!arr.has_capacity());
    }
}
