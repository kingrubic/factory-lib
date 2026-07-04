//! Fluid tank SoA storage for Universe-level tank management.
//!
//! Tanks provide pool capacity to fluid networks and are attached to fluid nodes.
//! This module provides the SoA storage for tank data, used by Universe to track
//! tanks across all fluid networks.
//!
//! ## Slot lifecycle invariants
//!
//! `FluidTankId` is a narrow `u16` slot index; the per-slot
//! `generations: Vec<FluidTankGeneration>` sidecar lives inside this struct and is consulted
//! only at wire ingress via `Universe::validate_fluid_tank_ref`.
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
use factory_types::{FluidNodeId, FluidTankGeneration, FluidTankId, FluidVolume};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{BTreeSet, HashSet};

/// Bespoke tombstoned SoA for fluid tanks: narrow `u16` `FluidTankId` keys
/// with a `PackedBitmap` liveness bitmap and parallel `Vec` columns. See
/// the module doc block for the slot lifecycle invariants and the atomicity
/// contract in `crates/factory-core/src/utils/soa_lifecycle.rs`.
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
    generations: Vec<FluidTankGeneration>,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    FluidTankArrays,
    FluidTankId,
    narrow,
    u16,
    generation = FluidTankGeneration,
    columns = [capacity, node]
);

impl FluidTankArrays {
    /// Creates an empty tank array.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a new tank and returns its ID.
    pub fn add(&mut self, capacity: FluidVolume, node: FluidNodeId) -> FluidTankId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.capacity[idx] = capacity;
            self.node[idx] = node;
            self.dead_count -= 1;
            FluidTankId::new(reuse_idx)
        } else {
            let idx = self.capacity.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "FluidTankId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(FluidTankGeneration::ZERO);
            self.capacity.push(capacity);
            self.node.push(node);
            FluidTankId::new(idx as u16)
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

    /// Removes a tank by ID.
    ///
    /// Returns the tank's capacity if it existed and was removed.
    /// `tracking` (if `Some`) gets the tank's bit set in `tank_removed`
    /// so client cache pruning can observe the tombstone — pass `None`
    /// for server-only builds that don't track cache state.
    pub fn remove(
        &mut self,
        id: FluidTankId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> Option<FluidVolume> {
        if !self.is_valid(id) {
            return None;
        }
        let capacity = self.capacity[id.idx()];
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_tank_removed(self.generations.len(), id);
        }
        Some(capacity)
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
        self.generations.len().saturating_sub(self.dead_count)
    }

    /// Returns the slot count, including tombstoned slots. This is the
    /// upper bound for valid `FluidTankId` indices and the size used for
    /// per-tank bitmaps (e.g. `CacheTracking::tank_removed`).
    pub fn len(&self) -> usize {
        self.generations.len()
    }

    /// Returns true when no slots have ever been allocated (i.e. `len() == 0`).
    pub fn is_empty(&self) -> bool {
        self.generations.is_empty()
    }

    /// Returns an iterator over all alive tank IDs.
    #[cfg(test)]
    fn alive_tanks(&self) -> impl Iterator<Item = FluidTankId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(|idx| FluidTankId::new(idx as u16))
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

        let removed = tanks.remove(tank, None);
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
        tanks.remove(tank, None);

        // After tombstone (not yet reused), any access via the freed id
        // is liveness-rejected.
        assert_eq!(tanks.capacity(tank), None);
        assert_eq!(tanks.node(tank), None);

        // Narrow ids mean the freed id and the reused id
        // compare equal, and internal `is_valid` is pure liveness. So
        // the stale id transparently reads the reused slot's data.
        // Wire-level ABA detection lives in
        // `Universe::validate_fluid_tank_ref` via the sidecar.
        let tank2 = tanks.add(9999, node);
        assert_eq!(tank2.idx(), tank.idx());
        assert_eq!(tanks.generation(tank2.idx()).map(u16::from), Some(1));
        assert_eq!(tanks.capacity(tank2), Some(9999));
        assert_eq!(tanks.node(tank2), Some(node));
    }

    #[test]
    fn test_slot_reuse() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);

        let tank1 = tanks.add(1000, node);
        assert_eq!(tank1.idx(), 0);

        tanks.remove(tank1, None);
        let tank2 = tanks.add(2000, node);

        // Should reuse slot 0
        assert_eq!(tank2.idx(), 0);
        // Sidecar bumps on reuse; narrow ids compare equal but the
        // per-slot generation counter has advanced.
        assert_eq!(tanks.generation(tank2.idx()).map(u16::from), Some(1));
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

        tanks.remove(tank1, None);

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
    fn compact_tail_drops_trailing_dead_slots() {
        let mut tanks = FluidTankArrays::new();
        let node = FluidNodeId(0);
        let ids: Vec<_> = (0..10).map(|i| tanks.add(1000 + i, node)).collect();
        for id in ids.iter().skip(5) {
            tanks.remove(*id, None);
        }
        tanks.compact_tail();
        assert_eq!(tanks.generations().len(), 5);
        assert_eq!(tanks.dead_count(), 0);
        let new_id = tanks.add(99, node);
        assert_eq!(new_id.idx(), 5);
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
