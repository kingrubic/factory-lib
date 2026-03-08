//! Fluid passive source SoA storage for World-level source management.
//!
//! Passive sources provide constant fluid production to networks and are
//! attached to fluid nodes. This module provides the SoA storage for source
//! data, used by World to track sources across all fluid networks.

use factory_types::{FluidNodeId, FluidRate, PassiveFluidSourceId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// SoA storage for passive fluid sources.
///
/// Sources are attached to fluid nodes (not directly to networks).
/// The network ID is derived from the node's network membership.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PassiveFluidSourceArrays {
    /// Source production rates in mB/tick.
    rate: Vec<FluidRate>,
    /// Which fluid node each source is attached to.
    node: Vec<FluidNodeId>,
    /// Tombstone tracking for source removal.
    tombstones: Vec<bool>,
    /// Number of alive (non-tombstoned) sources.
    alive_count: usize,
    /// Next generation for ID allocation.
    next_gen: u32,
}

impl PassiveFluidSourceArrays {
    /// Creates an empty source array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new passive fluid source and returns its ID.
    pub fn add(&mut self, rate: FluidRate, node: FluidNodeId) -> PassiveFluidSourceId {
        let idx = self.rate.len() as u32;
        let id = PassiveFluidSourceId::new(idx, self.next_gen);
        self.next_gen = self.next_gen.wrapping_add(1);

        self.rate.push(rate);
        self.node.push(node);
        self.tombstones.push(false);
        self.alive_count += 1;

        id
    }

    /// Removes a source by ID.
    ///
    /// Returns the source's rate if it existed and was removed.
    pub fn remove(&mut self, id: PassiveFluidSourceId) -> Option<FluidRate> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }

        self.tombstones[idx] = true;
        self.alive_count -= 1;
        Some(self.rate[idx])
    }

    /// Returns the rate of a source.
    pub fn rate(&self, id: PassiveFluidSourceId) -> Option<FluidRate> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }
        Some(self.rate[idx])
    }

    /// Returns the node a source is attached to.
    pub fn node(&self, id: PassiveFluidSourceId) -> Option<FluidNodeId> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }
        Some(self.node[idx])
    }

    /// Returns the number of alive sources.
    pub fn alive_count(&self) -> usize {
        self.alive_count
    }

    /// Returns total production rate for all sources attached to a given node.
    pub fn total_rate_on_node(&self, node: FluidNodeId) -> FluidRate {
        self.tombstones
            .iter()
            .enumerate()
            .filter(|(_, tombstoned)| !**tombstoned)
            .filter(|(idx, _)| self.node[*idx] == node)
            .map(|(idx, _)| self.rate[idx])
            .sum()
    }

    /// Returns total production rate for all sources attached to any of the given nodes.
    pub fn total_rate_on_nodes(&self, nodes: &[FluidNodeId]) -> FluidRate {
        self.tombstones
            .iter()
            .enumerate()
            .filter(|(_, tombstoned)| !**tombstoned)
            .filter(|(idx, _)| nodes.contains(&self.node[*idx]))
            .map(|(idx, _)| self.rate[idx])
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_and_query() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node = FluidNodeId(0);

        let src1 = sources.add(100, node);
        let src2 = sources.add(200, node);

        assert_eq!(sources.rate(src1), Some(100));
        assert_eq!(sources.rate(src2), Some(200));
        assert_eq!(sources.node(src1), Some(node));
        assert_eq!(sources.alive_count(), 2);
    }

    #[test]
    fn test_remove() {
        let mut sources = PassiveFluidSourceArrays::new();
        let node = FluidNodeId(0);

        let src = sources.add(100, node);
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

        sources.add(100, node_a);
        sources.add(200, node_a);
        sources.add(300, node_b);

        assert_eq!(sources.total_rate_on_node(node_a), 300);
        assert_eq!(sources.total_rate_on_node(node_b), 300);
    }
}
