//! Fluid passive source SoA storage for World-level source management.
//!
//! Passive sources provide constant fluid production to networks and are
//! attached to fluid nodes. This module provides the SoA storage for source
//! data, used by World to track sources across all fluid networks.

use crate::utils::PackedBitmap;
use factory_types::{FluidNodeId, FluidRate, PassiveFluidSourceId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::HashSet;

/// SoA storage for passive fluid sources.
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
    generations: Vec<u16>,
    /// Free list of reusable slot indices.
    free_list: Vec<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
    /// Number of alive (non-tombstoned) sources.
    alive_count: usize,
}

impl PassiveFluidSourceArrays {
    /// Creates an empty source array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new passive fluid source (unattached) and returns its ID.
    ///
    /// The source starts unattached. Use the World-level `attach_passive_fluid_source`
    /// to bind it to a fluid node.
    pub fn add(&mut self, rate: FluidRate) -> PassiveFluidSourceId {
        if let Some(reuse_idx) = self.free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.rate[idx] = rate;
            self.node[idx] = FluidNodeId::NONE;
            self.dead_count -= 1;
            self.alive_count += 1;
            PassiveFluidSourceId::new(reuse_idx, generation)
        } else {
            let idx = self.rate.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.rate.push(rate);
            self.node.push(FluidNodeId::NONE);
            self.alive_count += 1;
            PassiveFluidSourceId::new(idx as u16, 0)
        }
    }

    /// Returns whether an ID is valid (alive with matching generation).
    pub(crate) fn is_valid(&self, id: PassiveFluidSourceId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation()
    }

    /// Removes a source by ID.
    ///
    /// Returns the source's rate if it existed and was removed.
    pub fn remove(&mut self, id: PassiveFluidSourceId) -> Option<FluidRate> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();

        self.is_alive.clear_bit(idx);
        self.dead_count += 1;
        self.alive_count -= 1;
        self.free_list.push(idx as u16);
        Some(self.rate[idx])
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
        self.alive_count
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassiveFluidSourceError {
    /// The source ID does not exist.
    SourceNotFound(PassiveFluidSourceId),
    /// The source is not attached to any fluid node.
    NotAttached,
}

impl std::fmt::Display for PassiveFluidSourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SourceNotFound(id) => write!(f, "passive fluid source {:?} not found", id),
            Self::NotAttached => {
                write!(f, "passive fluid source is not attached to any fluid node")
            }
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

        // Stale ID should not access new data
        let src2 = sources.add(999);
        sources.node[src2.idx()] = node;
        assert_eq!(sources.rate(src), None);
        assert_eq!(sources.rate(src2), Some(999));
        assert_eq!(sources.node(src), None);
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
        // But with a new generation
        assert_ne!(src1.generation(), src2.generation());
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
}
