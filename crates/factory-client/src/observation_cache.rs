//! Observation caching for efficient per-frame rendering.
//!
//! This module provides persistent observation sets and cached states to avoid
//! per-frame allocations. The game engine sets which entities to observe (based
//! on camera culling), and the client updates their states in-place.
//!
//! # Design
//!
//! - **Observed sets**: `Vec<ID>` kept sorted for O(log n) binary search
//! - **State cache**: `HashMap<ID, State>` updated in-place
//! - **No per-frame allocation**: States are updated, not recreated
//!
//! # Usage
//!
//! ```ignore
//! // Set visible entities (on camera change)
//! client.set_observed_factories(segment_id, &visible_factory_ids);
//! client.set_observed_belts(segment_id, &visible_belt_ids);
//!
//! // Update observations (after run_tick)
//! client.update_observations(segment_id);
//!
//! // Access cached states (no allocation)
//! for (id, state) in client.factory_states(segment_id) {
//!     render_factory(id, state.progress);
//! }
//! ```

use factory_core::production::ObservedFactoryState;
use factory_types::{BeltId, FactoryId};
use std::collections::HashMap;

/// Per-segment observation cache for efficient rendering.
///
/// Maintains sets of observed entities and their cached states.
/// States are updated in-place to avoid per-frame allocations.
#[derive(Debug, Clone, Default)]
pub struct SegmentObservationCache {
    /// Factory IDs to observe, kept sorted for binary search.
    observed_factories: Vec<FactoryId>,
    /// Cached factory states, updated in-place.
    factory_states: HashMap<FactoryId, ObservedFactoryState>,

    /// Belt IDs to observe, kept sorted for binary search.
    observed_belts: Vec<BeltId>,

    /// Whether stale entries need cleanup (set on unobserve).
    needs_cleanup: bool,
}

impl SegmentObservationCache {
    /// Creates a new empty observation cache.
    pub fn new() -> Self {
        Self::default()
    }

    // === Factory Observation ===

    /// Returns the observed factory IDs.
    pub fn observed_factories(&self) -> &[FactoryId] {
        &self.observed_factories
    }

    /// Returns the cached factory states.
    pub fn factory_states(&self) -> &HashMap<FactoryId, ObservedFactoryState> {
        &self.factory_states
    }

    /// Returns a mutable reference to the factory states for updating.
    pub(crate) fn factory_states_mut(&mut self) -> &mut HashMap<FactoryId, ObservedFactoryState> {
        &mut self.factory_states
    }

    /// Sets the observed factories (replaces current set).
    ///
    /// Use this for bulk updates after camera frustum culling.
    /// The IDs will be sorted internally for efficient lookup.
    pub fn set_observed_factories(&mut self, ids: &[FactoryId]) {
        self.observed_factories.clear();
        self.observed_factories.extend_from_slice(ids);
        self.observed_factories.sort_unstable();
        self.observed_factories.dedup();
        self.needs_cleanup = true;
    }

    /// Adds a factory to the observation set.
    ///
    /// No-op if already observed. Maintains sorted order.
    pub fn observe_factory(&mut self, id: FactoryId) {
        match self.observed_factories.binary_search(&id) {
            Ok(_) => {} // Already observed
            Err(pos) => self.observed_factories.insert(pos, id),
        }
    }

    /// Removes a factory from the observation set.
    ///
    /// The cached state is kept until cleanup to avoid HashMap churn.
    pub fn unobserve_factory(&mut self, id: FactoryId) {
        if let Ok(pos) = self.observed_factories.binary_search(&id) {
            self.observed_factories.remove(pos);
            self.needs_cleanup = true;
        }
    }

    /// Returns whether a factory is being observed.
    pub fn is_factory_observed(&self, id: FactoryId) -> bool {
        self.observed_factories.binary_search(&id).is_ok()
    }

    // === Belt Observation ===

    /// Returns the observed belt IDs.
    pub fn observed_belts(&self) -> &[BeltId] {
        &self.observed_belts
    }

    /// Sets the observed belts (replaces current set).
    ///
    /// Use this for bulk updates after camera frustum culling.
    /// The IDs will be sorted internally for efficient lookup.
    pub fn set_observed_belts(&mut self, ids: &[BeltId]) {
        self.observed_belts.clear();
        self.observed_belts.extend_from_slice(ids);
        self.observed_belts.sort_unstable();
        self.observed_belts.dedup();
    }

    /// Adds a belt to the observation set.
    ///
    /// No-op if already observed. Maintains sorted order.
    pub fn observe_belt(&mut self, id: BeltId) {
        match self.observed_belts.binary_search(&id) {
            Ok(_) => {} // Already observed
            Err(pos) => self.observed_belts.insert(pos, id),
        }
    }

    /// Removes a belt from the observation set.
    pub fn unobserve_belt(&mut self, id: BeltId) {
        if let Ok(pos) = self.observed_belts.binary_search(&id) {
            self.observed_belts.remove(pos);
        }
    }

    /// Returns whether a belt is being observed.
    pub fn is_belt_observed(&self, id: BeltId) -> bool {
        self.observed_belts.binary_search(&id).is_ok()
    }

    // === Cleanup ===

    /// Removes stale entries from the state cache.
    ///
    /// Call periodically (not every frame) to free memory from unobserved entities.
    pub fn cleanup_stale_entries(&mut self) {
        if self.needs_cleanup {
            self.factory_states
                .retain(|id, _| self.observed_factories.binary_search(id).is_ok());
            self.needs_cleanup = false;
        }
    }

    /// Clears all observed entities and cached states.
    pub fn clear(&mut self) {
        self.observed_factories.clear();
        self.factory_states.clear();
        self.observed_belts.clear();
        self.needs_cleanup = false;
    }

    /// Returns the number of observed factories.
    pub fn factory_count(&self) -> usize {
        self.observed_factories.len()
    }

    /// Returns the number of observed belts.
    pub fn belt_count(&self) -> usize {
        self.observed_belts.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_factory_id(idx: u32) -> FactoryId {
        FactoryId::new(idx, 0)
    }

    fn make_belt_id(idx: u32) -> BeltId {
        BeltId::new(idx, 0)
    }

    #[test]
    fn set_observed_factories_sorts_and_dedupes() {
        let mut cache = SegmentObservationCache::new();

        // Set with duplicates and out of order
        cache.set_observed_factories(&[
            make_factory_id(3),
            make_factory_id(1),
            make_factory_id(2),
            make_factory_id(1), // duplicate
        ]);

        assert_eq!(cache.factory_count(), 3);
        assert!(cache.is_factory_observed(make_factory_id(1)));
        assert!(cache.is_factory_observed(make_factory_id(2)));
        assert!(cache.is_factory_observed(make_factory_id(3)));
    }

    #[test]
    fn observe_unobserve_factory() {
        let mut cache = SegmentObservationCache::new();

        cache.observe_factory(make_factory_id(2));
        cache.observe_factory(make_factory_id(1));
        cache.observe_factory(make_factory_id(2)); // duplicate, should be no-op

        assert_eq!(cache.factory_count(), 2);
        assert!(cache.is_factory_observed(make_factory_id(1)));
        assert!(cache.is_factory_observed(make_factory_id(2)));

        cache.unobserve_factory(make_factory_id(1));
        assert_eq!(cache.factory_count(), 1);
        assert!(!cache.is_factory_observed(make_factory_id(1)));
        assert!(cache.is_factory_observed(make_factory_id(2)));
    }

    #[test]
    fn set_observed_belts_sorts_and_dedupes() {
        let mut cache = SegmentObservationCache::new();

        cache.set_observed_belts(&[
            make_belt_id(3),
            make_belt_id(1),
            make_belt_id(2),
            make_belt_id(1),
        ]);

        assert_eq!(cache.belt_count(), 3);
        assert!(cache.is_belt_observed(make_belt_id(1)));
        assert!(cache.is_belt_observed(make_belt_id(2)));
        assert!(cache.is_belt_observed(make_belt_id(3)));
    }

    #[test]
    fn observe_unobserve_belt() {
        let mut cache = SegmentObservationCache::new();

        cache.observe_belt(make_belt_id(2));
        cache.observe_belt(make_belt_id(1));
        cache.observe_belt(make_belt_id(2)); // duplicate, should be no-op

        assert_eq!(cache.belt_count(), 2);
        assert!(cache.is_belt_observed(make_belt_id(1)));
        assert!(cache.is_belt_observed(make_belt_id(2)));

        cache.unobserve_belt(make_belt_id(1));
        assert_eq!(cache.belt_count(), 1);
        assert!(!cache.is_belt_observed(make_belt_id(1)));
        assert!(cache.is_belt_observed(make_belt_id(2)));
    }

    #[test]
    fn cleanup_removes_stale_factory_states() {
        let mut cache = SegmentObservationCache::new();

        // Observe two factories
        cache.observe_factory(make_factory_id(1));
        cache.observe_factory(make_factory_id(2));

        // Simulate cached states (normally done by update_observations)
        cache.factory_states.insert(
            make_factory_id(1),
            ObservedFactoryState {
                factory_id: make_factory_id(1),
                remaining_ticks: 0,
                ticks_per_cycle: 10,
                progress: 1.0,
                is_online: true,
                power_satisfaction: 1024,
            },
        );
        cache.factory_states.insert(
            make_factory_id(2),
            ObservedFactoryState {
                factory_id: make_factory_id(2),
                remaining_ticks: 5,
                ticks_per_cycle: 10,
                progress: 0.5,
                is_online: true,
                power_satisfaction: 1024,
            },
        );

        // Unobserve factory 1
        cache.unobserve_factory(make_factory_id(1));

        // State still cached (lazy cleanup)
        assert_eq!(cache.factory_states.len(), 2);

        // Cleanup removes stale entry
        cache.cleanup_stale_entries();
        assert_eq!(cache.factory_states.len(), 1);
        assert!(cache.factory_states.contains_key(&make_factory_id(2)));
    }
}
