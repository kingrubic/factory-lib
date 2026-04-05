//! Fluid tank SoA storage for World-level tank management.
//!
//! Tanks provide pool capacity to fluid networks and are attached to fluid nodes.
//! This module provides the SoA storage for tank data, used by World to track
//! tanks across all fluid networks.

use crate::utils::PackedBitmap;
use factory_types::{FluidNodeId, FluidTankId, FluidVolume};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::HashSet;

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
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Per-slot generation counters for stale ID detection.
    generations: Vec<u16>,
    /// Free list of reusable slot indices.
    free_list: Vec<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
    /// Number of alive (non-tombstoned) tanks.
    alive_count: usize,
}

impl FluidTankArrays {
    /// Creates an empty tank array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new tank and returns its ID.
    pub fn add(&mut self, capacity: FluidVolume, node: FluidNodeId) -> FluidTankId {
        if let Some(reuse_idx) = self.free_list.pop() {
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.capacity[idx] = capacity;
            self.node[idx] = node;
            self.dead_count -= 1;
            self.alive_count += 1;
            FluidTankId::new(reuse_idx, generation)
        } else {
            let idx = self.capacity.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.capacity.push(capacity);
            self.node.push(node);
            self.alive_count += 1;
            FluidTankId::new(idx as u16, 0)
        }
    }

    /// Returns whether an ID is valid (alive with matching generation).
    fn is_valid(&self, id: FluidTankId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation()
    }

    /// Removes a tank by ID.
    ///
    /// Returns the tank's capacity if it existed and was removed.
    pub fn remove(&mut self, id: FluidTankId) -> Option<FluidVolume> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();

        self.is_alive.clear_bit(idx);
        self.dead_count += 1;
        self.alive_count -= 1;
        self.free_list.push(idx as u16);
        Some(self.capacity[idx])
    }

    /// Returns the capacity of a tank.
    pub fn capacity(&self, id: FluidTankId) -> Option<FluidVolume> {
        if !self.is_valid(id) {
            return None;
        }
        Some(self.capacity[id.idx()])
    }

    /// Returns the node a tank is attached to.
    pub fn node(&self, id: FluidTankId) -> Option<FluidNodeId> {
        if !self.is_valid(id) {
            return None;
        }
        Some(self.node[id.idx()])
    }

    /// Returns the number of alive tanks.
    pub fn alive_count(&self) -> usize {
        self.alive_count
    }

    /// Returns an iterator over all alive tank IDs with correct generations.
    #[cfg(test)]
    fn alive_tanks(&self) -> impl Iterator<Item = FluidTankId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(|idx| FluidTankId::new(idx as u16, self.generations[idx]))
    }

    /// Returns total capacity for all tanks attached to a given node.
    pub fn total_capacity_on_node(&self, node: FluidNodeId) -> FluidVolume {
        self.is_alive
            .iter_set_bits()
            .filter(|&idx| self.node[idx] == node)
            .map(|idx| self.capacity[idx])
            .sum()
    }

    /// Returns total capacity for all tanks attached to any of the given nodes.
    pub fn total_capacity_on_nodes(&self, nodes: &HashSet<FluidNodeId>) -> FluidVolume {
        self.is_alive
            .iter_set_bits()
            .filter(|&idx| nodes.contains(&self.node[idx]))
            .map(|idx| self.capacity[idx])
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

    #[test]
    fn test_generation_check_after_remove() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank = tanks.add(1000, node);
        tanks.remove(tank);

        // Stale ID should not access new data
        let tank2 = tanks.add(9999, node);
        assert_eq!(tanks.capacity(tank), None);
        assert_eq!(tanks.capacity(tank2), Some(9999));
        assert_eq!(tanks.node(tank), None);
        assert_eq!(tanks.node(tank2), Some(node));
    }

    #[test]
    fn test_slot_reuse() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank1 = tanks.add(1000, node);
        assert_eq!(tank1.idx(), 0);

        tanks.remove(tank1);
        let tank2 = tanks.add(2000, node);

        // Should reuse slot 0
        assert_eq!(tank2.idx(), 0);
        // But with a new generation
        assert_ne!(tank1.generation(), tank2.generation());
        assert_eq!(tanks.capacity(tank2), Some(2000));
        assert_eq!(tanks.alive_count(), 1);
    }

    #[test]
    fn test_alive_tanks() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank1 = tanks.add(1000, node);
        let _tank2 = tanks.add(2000, node);
        let _tank3 = tanks.add(3000, node);

        tanks.remove(tank1);

        let alive: Vec<FluidTankId> = tanks.alive_tanks().collect();
        assert_eq!(alive.len(), 2);
        // tank2 at idx 1, tank3 at idx 2
        assert_eq!(alive[0].idx(), 1);
        assert_eq!(alive[1].idx(), 2);
        // Verify the IDs have correct generations (can be used to access)
        for id in &alive {
            assert!(tanks.capacity(*id).is_some());
        }
    }

    #[test]
    fn test_total_capacity_on_nodes() {
        let mut tanks = FluidTankArrays::new();
        let node_a = FluidNodeId(0);
        let node_b = FluidNodeId(1);
        let node_c = FluidNodeId(2);

        tanks.add(1000, node_a);
        tanks.add(2000, node_b);
        tanks.add(3000, node_c);

        let nodes: HashSet<FluidNodeId> = [node_a, node_b].into_iter().collect();
        assert_eq!(tanks.total_capacity_on_nodes(&nodes), 3000);
    }
}
