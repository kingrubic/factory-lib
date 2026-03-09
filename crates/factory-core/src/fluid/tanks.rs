//! Fluid tank SoA storage for World-level tank management.
//!
//! Tanks provide pool capacity to fluid networks and are attached to fluid nodes.
//! This module provides the SoA storage for tank data, used by World to track
//! tanks across all fluid networks.

use factory_types::{FluidNodeId, FluidTankId, FluidVolume};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// SoA storage for fluid tanks.
///
/// Tanks are attached to fluid nodes (not directly to networks).
/// The network ID is derived from the node's network membership.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidTankArrays {
    /// Tank capacities in millibuckets (mB).
    capacity: Vec<FluidVolume>,
    /// Which fluid node each tank is attached to.
    node: Vec<FluidNodeId>,
    /// Tombstone tracking for tank removal.
    tombstones: Vec<bool>,
    /// Number of alive (non-tombstoned) tanks.
    alive_count: usize,
    /// Next generation for ID allocation.
    next_gen: u32,
}

impl FluidTankArrays {
    /// Creates an empty tank array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new tank and returns its ID.
    pub fn add(&mut self, capacity: FluidVolume, node: FluidNodeId) -> FluidTankId {
        let idx = self.capacity.len() as u32;
        let id = FluidTankId::new(idx, self.next_gen);
        self.next_gen = self.next_gen.wrapping_add(1);

        self.capacity.push(capacity);
        self.node.push(node);
        self.tombstones.push(false);
        self.alive_count += 1;

        id
    }

    /// Removes a tank by ID.
    ///
    /// Returns the tank's capacity if it existed and was removed.
    pub fn remove(&mut self, id: FluidTankId) -> Option<FluidVolume> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }

        self.tombstones[idx] = true;
        self.alive_count -= 1;
        Some(self.capacity[idx])
    }

    /// Returns the capacity of a tank.
    pub fn capacity(&self, id: FluidTankId) -> Option<FluidVolume> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }
        Some(self.capacity[idx])
    }

    /// Returns the node a tank is attached to.
    pub fn node(&self, id: FluidTankId) -> Option<FluidNodeId> {
        let idx = id.idx();
        if idx >= self.tombstones.len() || self.tombstones[idx] {
            return None;
        }
        Some(self.node[idx])
    }

    /// Returns the number of alive tanks.
    pub fn alive_count(&self) -> usize {
        self.alive_count
    }

    /// Returns an iterator over all alive tank indices.
    ///
    /// The returned IDs use generation 0 regardless of actual generation.
    /// They are valid for index-based access within this array but should not
    /// be used as externally-facing identifiers if generation checks are added.
    #[allow(dead_code)]
    pub(crate) fn alive_tanks(&self) -> impl Iterator<Item = FluidTankId> + '_ {
        self.tombstones
            .iter()
            .enumerate()
            .filter(|(_, tombstoned)| !**tombstoned)
            .map(|(idx, _)| FluidTankId::new(idx as u32, 0))
    }

    /// Returns total capacity for all tanks attached to a given node.
    pub fn total_capacity_on_node(&self, node: FluidNodeId) -> FluidVolume {
        self.tombstones
            .iter()
            .enumerate()
            .filter(|(_, tombstoned)| !**tombstoned)
            .filter(|(idx, _)| self.node[*idx] == node)
            .map(|(idx, _)| self.capacity[idx])
            .sum()
    }

    /// Returns total capacity for all tanks attached to any of the given nodes.
    pub fn total_capacity_on_nodes(&self, nodes: &[FluidNodeId]) -> FluidVolume {
        self.tombstones
            .iter()
            .enumerate()
            .filter(|(_, tombstoned)| !**tombstoned)
            .filter(|(idx, _)| nodes.contains(&self.node[*idx]))
            .map(|(idx, _)| self.capacity[idx])
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_and_query() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank1 = tanks.add(1000, node);
        let tank2 = tanks.add(2000, node);

        assert_eq!(tanks.capacity(tank1), Some(1000));
        assert_eq!(tanks.capacity(tank2), Some(2000));
        assert_eq!(tanks.node(tank1), Some(node));
        assert_eq!(tanks.alive_count(), 2);
    }

    #[test]
    fn test_remove() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank = tanks.add(1000, node);
        assert_eq!(tanks.alive_count(), 1);

        let removed = tanks.remove(tank);
        assert_eq!(removed, Some(1000));
        assert_eq!(tanks.alive_count(), 0);
        assert_eq!(tanks.capacity(tank), None);
    }

    #[test]
    fn test_total_capacity_on_node() {
        let mut tanks = FluidTankArrays::new();
        let node_a = FluidNodeId(0);
        let node_b = FluidNodeId(1);

        tanks.add(1000, node_a);
        tanks.add(2000, node_a);
        tanks.add(3000, node_b);

        assert_eq!(tanks.total_capacity_on_node(node_a), 3000);
        assert_eq!(tanks.total_capacity_on_node(node_b), 3000);
    }
}
