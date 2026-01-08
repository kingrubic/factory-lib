//! Client-side rendering and observation services.
//!
//! This module contains `ClientServices`, which manages belt caches and observation
//! caches for efficient rendering. These services work with any World/Segment source
//! and do not own simulation state.
//!
//! Used by all game modes that have a local player (single player, remote client,
//! listen server host).

use std::collections::HashMap;

use factory_core::logistics::{Belt, BeltItemPosition};
use factory_core::production::{FactoryArrays, ObservedFactoryState};
use factory_core::world::WokenEntities;
use factory_types::{BeltId, FactoryId, SegmentId, Ticks};

use crate::belt_cache::LocalBeltCache;
use crate::observation_cache::SegmentObservationCache;

/// Client-side rendering and observation services.
///
/// Works with any World/Segment source - does not own simulation state.
/// Manages per-segment belt position caches and observation caches for
/// efficient per-frame rendering.
#[derive(Debug, Default)]
pub struct ClientServices {
    /// Per-segment belt position caches for efficient rendering.
    belt_caches: HashMap<SegmentId, LocalBeltCache>,
    /// Per-segment observation caches for factories/belts.
    observation_caches: HashMap<SegmentId, SegmentObservationCache>,
}

impl ClientServices {
    /// Creates new empty client services.
    pub fn new() -> Self {
        Self::default()
    }

    // === Belt Cache Operations ===

    /// Returns a reference to the belt cache for a segment.
    ///
    /// Use this for per-frame position queries with cheap interpolation.
    pub fn belt_cache(&self, segment_id: SegmentId) -> Option<&LocalBeltCache> {
        self.belt_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the belt cache for a segment.
    pub fn belt_cache_mut(&mut self, segment_id: SegmentId) -> Option<&mut LocalBeltCache> {
        self.belt_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the belt cache, creating it if needed.
    pub fn ensure_belt_cache(&mut self, segment_id: SegmentId) -> &mut LocalBeltCache {
        self.belt_caches.entry(segment_id).or_default()
    }

    /// Syncs belt caches for woken belts after a tick runs.
    ///
    /// Call this after `segment.run()` to update belt caches with the latest
    /// positions for belts that changed this tick.
    pub fn sync_woken_belts(
        &mut self,
        segment_id: SegmentId,
        woken: &WokenEntities,
        belts: &[Belt],
        tick: Ticks,
    ) {
        let cache = self.belt_caches.entry(segment_id).or_default();
        cache.sync_woken(&woken.belts, belts, tick);
    }

    // === Observation Cache Operations ===

    /// Returns a reference to the observation cache for a segment.
    pub fn observation_cache(&self, segment_id: SegmentId) -> Option<&SegmentObservationCache> {
        self.observation_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the observation cache for a segment.
    pub fn observation_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut SegmentObservationCache> {
        self.observation_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the observation cache, creating it if needed.
    pub fn ensure_observation_cache(
        &mut self,
        segment_id: SegmentId,
    ) -> &mut SegmentObservationCache {
        self.observation_caches.entry(segment_id).or_default()
    }

    /// Sets the factories to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which factories are visible.
    /// Call `update_factory_observations()` after to populate the state cache.
    pub fn set_observed_factories(&mut self, segment_id: SegmentId, ids: &[FactoryId]) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .set_observed_factories(ids);
    }

    /// Sets the belts to observe for a segment (replaces current set).
    ///
    /// Use this after camera frustum culling to set which belts are visible.
    /// Belt positions are read via `belt_cache().positions_at()`.
    pub fn set_observed_belts(&mut self, segment_id: SegmentId, ids: &[BeltId]) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .set_observed_belts(ids);
    }

    /// Adds a factory to the observation set.
    pub fn observe_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .observe_factory(id);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.unobserve_factory(id);
        }
    }

    /// Adds a belt to the observation set.
    pub fn observe_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        self.observation_caches
            .entry(segment_id)
            .or_default()
            .observe_belt(id);
    }

    /// Removes a belt from the observation set.
    pub fn unobserve_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.unobserve_belt(id);
        }
    }

    /// Updates all observed factory states for a segment.
    ///
    /// Call this after `run_tick()` to refresh cached states.
    /// States are updated in-place to avoid allocations.
    pub fn update_factory_observations(
        &mut self,
        segment_id: SegmentId,
        factory_arrays: &FactoryArrays,
        power_satisfactions: &[u64],
    ) {
        let Some(cache) = self.observation_caches.get_mut(&segment_id) else {
            return;
        };

        // Collect observed IDs first to avoid holding an immutable borrow on cache
        let observed_ids: Vec<_> = cache.observed_factories().to_vec();
        let states = cache.factory_states_mut();
        for id in observed_ids {
            if let Some(state) = factory_arrays.observe_at(id, power_satisfactions) {
                states.insert(id, state);
            }
        }
    }

    /// Returns the cached factory states for a segment (no allocation).
    ///
    /// Returns `None` if the segment has no observation cache.
    pub fn factory_states(
        &self,
        segment_id: SegmentId,
    ) -> Option<&HashMap<FactoryId, ObservedFactoryState>> {
        self.observation_caches
            .get(&segment_id)
            .map(|c| c.factory_states())
    }

    /// Iterates over observed belt positions for a segment.
    ///
    /// Yields `(BeltId, Iterator<BeltItemPosition>)` for each observed belt.
    /// Belt positions are interpolated from the belt cache.
    pub fn observed_belt_positions(
        &self,
        segment_id: SegmentId,
        tick: Ticks,
    ) -> Option<impl Iterator<Item = (BeltId, impl Iterator<Item = BeltItemPosition> + '_)> + '_>
    {
        let cache = self.observation_caches.get(&segment_id)?;
        let belt_cache = self.belt_caches.get(&segment_id)?;

        Some(cache.observed_belts().iter().filter_map(move |&belt_id| {
            belt_cache
                .positions_at(belt_id, tick)
                .map(|positions| (belt_id, positions))
        }))
    }

    /// Cleans up stale entries from the observation cache.
    ///
    /// Call periodically (not every frame) to free memory.
    pub fn cleanup_observations(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.observation_caches.get_mut(&segment_id) {
            cache.cleanup_stale_entries();
        }
    }

    /// Removes all caches for a segment.
    pub fn remove_segment(&mut self, segment_id: SegmentId) {
        self.belt_caches.remove(&segment_id);
        self.observation_caches.remove(&segment_id);
    }

    /// Returns the number of segments with belt caches.
    pub fn belt_cache_count(&self) -> usize {
        self.belt_caches.len()
    }

    /// Returns the number of segments with observation caches.
    pub fn observation_cache_count(&self) -> usize {
        self.observation_caches.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_services_are_empty() {
        let services = ClientServices::new();
        assert_eq!(services.belt_cache_count(), 0);
        assert_eq!(services.observation_cache_count(), 0);
    }

    #[test]
    fn ensure_belt_cache_creates_on_demand() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(42);

        assert!(services.belt_cache(segment_id).is_none());

        let _cache = services.ensure_belt_cache(segment_id);
        assert!(services.belt_cache(segment_id).is_some());
        assert_eq!(services.belt_cache_count(), 1);
    }

    #[test]
    fn ensure_observation_cache_creates_on_demand() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(42);

        assert!(services.observation_cache(segment_id).is_none());

        let _cache = services.ensure_observation_cache(segment_id);
        assert!(services.observation_cache(segment_id).is_some());
        assert_eq!(services.observation_cache_count(), 1);
    }

    #[test]
    fn remove_segment_clears_both_caches() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(42);

        services.ensure_belt_cache(segment_id);
        services.ensure_observation_cache(segment_id);
        assert_eq!(services.belt_cache_count(), 1);
        assert_eq!(services.observation_cache_count(), 1);

        services.remove_segment(segment_id);
        assert_eq!(services.belt_cache_count(), 0);
        assert_eq!(services.observation_cache_count(), 0);
    }

    #[test]
    fn set_observed_factories_creates_cache() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(0);
        let factory_id = FactoryId::new(0, 0);

        services.set_observed_factories(segment_id, &[factory_id]);

        let cache = services.observation_cache(segment_id).unwrap();
        assert!(cache.observed_factories().contains(&factory_id));
    }

    #[test]
    fn observe_unobserve_factory() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(0);
        let factory_id = FactoryId::new(1, 0);

        services.observe_factory(segment_id, factory_id);
        assert!(
            services
                .observation_cache(segment_id)
                .unwrap()
                .observed_factories()
                .contains(&factory_id)
        );

        services.unobserve_factory(segment_id, factory_id);
        assert!(
            !services
                .observation_cache(segment_id)
                .unwrap()
                .observed_factories()
                .contains(&factory_id)
        );
    }

    #[test]
    fn observe_unobserve_belt() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId(0);
        let belt_id = BeltId::new(1, 0);

        services.observe_belt(segment_id, belt_id);
        assert!(
            services
                .observation_cache(segment_id)
                .unwrap()
                .observed_belts()
                .contains(&belt_id)
        );

        services.unobserve_belt(segment_id, belt_id);
        assert!(
            !services
                .observation_cache(segment_id)
                .unwrap()
                .observed_belts()
                .contains(&belt_id)
        );
    }
}
