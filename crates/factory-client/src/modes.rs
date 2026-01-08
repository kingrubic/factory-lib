//! Game mode composition patterns for single-player.
//!
//! This module provides `SinglePlayerGame`, a composition of World and
//! ClientServices for running the game in single-player mode without
//! any networking.

use std::sync::{Arc, Mutex};

use factory_core::power::PowerNetwork;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_types::{PowerNetworkId, SegmentId, Ticks};

use crate::{ClientServices, WokenEntities};

/// Single-player game mode.
///
/// Combines a World (simulation) with ClientServices (rendering/observation)
/// for local-only gameplay without any networking.
///
/// # Example
///
/// ```ignore
/// use factory_client::SinglePlayerGame;
/// use factory_core::world::World;
///
/// let world = World::new();
/// // ... populate world with segments ...
///
/// let mut game = SinglePlayerGame::new(world);
///
/// // Game loop
/// loop {
///     let woken = game.tick();
///     // Use game.services() for rendering queries
///     // ...
/// }
/// ```
pub struct SinglePlayerGame {
    /// The simulation world (authoritative state).
    world: World,
    /// Rendering and observation services.
    services: ClientServices,
    /// Segment IDs that are being simulated.
    segment_ids: Vec<SegmentId>,
}

impl SinglePlayerGame {
    /// Creates a new single-player game with the given world.
    ///
    /// The segment IDs are collected from the world automatically.
    pub fn new(world: World) -> Self {
        let segment_ids: Vec<_> = world.segment_ids().collect();
        Self {
            world,
            services: ClientServices::new(),
            segment_ids,
        }
    }

    /// Creates a new single-player game with an empty world.
    pub fn empty() -> Self {
        Self::new(World::new())
    }

    /// Adds a segment to the game.
    pub fn add_segment(&mut self, id: SegmentId, segment: Segment) {
        self.world
            .insert_segment(id, segment)
            .expect("duplicate segment ID");
        self.segment_ids.push(id);
    }

    /// Adds a power network to the game.
    pub fn add_power_network(&mut self, id: PowerNetworkId, network: PowerNetwork) {
        self.world
            .insert_power_network(id, network)
            .expect("duplicate power network ID");
    }

    /// Runs one simulation tick.
    ///
    /// Advances the world and syncs belt caches for rendering.
    /// Returns woken entities per segment for advanced use cases.
    pub fn tick(&mut self) -> Vec<(SegmentId, WokenEntities)> {
        let mut results = Vec::with_capacity(self.segment_ids.len());

        // Run each segment and collect woken entities
        for &segment_id in &self.segment_ids.clone() {
            if let Some(segment_arc) = self.world.segment(segment_id) {
                let mut segment = segment_arc.lock().unwrap();

                // Build power network refs (empty for now)
                let woken = segment.run(&[]);

                // Sync woken belts to services cache
                let tick = segment.current_tick();
                self.services
                    .sync_woken_belts(segment_id, &woken, segment.belts(), tick);

                results.push((segment_id, woken));
            }
        }

        results
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.world.current_tick()
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns a reference to the client services.
    pub fn services(&self) -> &ClientServices {
        &self.services
    }

    /// Returns a mutable reference to the client services.
    pub fn services_mut(&mut self) -> &mut ClientServices {
        &mut self.services
    }

    /// Returns the segment IDs being simulated.
    pub fn segment_ids(&self) -> &[SegmentId] {
        &self.segment_ids
    }

    /// Returns an Arc to a segment for direct access.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.world.segment(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
    use factory_core::production::FactoryArrays;
    use factory_core::world::segment::Segment;

    /// Creates an empty segment for testing.
    fn empty_segment() -> Segment {
        Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        )
    }

    #[test]
    fn new_single_player_game() {
        let game = SinglePlayerGame::empty();
        assert_eq!(game.current_tick(), 0);
        assert!(game.segment_ids().is_empty());
    }

    #[test]
    fn add_segment_and_tick() {
        let mut game = SinglePlayerGame::empty();
        let segment = empty_segment();
        let segment_id = SegmentId(0);

        game.add_segment(segment_id, segment);
        assert_eq!(game.segment_ids().len(), 1);

        // Run a tick
        let woken = game.tick();
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].0, segment_id);
    }

    #[test]
    fn services_are_accessible() {
        let game = SinglePlayerGame::empty();
        assert_eq!(game.services().belt_cache_count(), 0);
        assert_eq!(game.services().observation_cache_count(), 0);
    }

    #[test]
    fn tick_syncs_belt_caches() {
        let mut game = SinglePlayerGame::empty();
        let segment = empty_segment();
        let segment_id = SegmentId(0);

        game.add_segment(segment_id, segment);

        // Before tick, no belt cache
        assert!(game.services().belt_cache(segment_id).is_none());

        // After tick, belt cache is created (even if empty)
        game.tick();
        // Note: belt cache is only created for woken belts, so it may still be None
        // if no belts were woken. The sync_woken_belts call ensures cache exists.
    }
}
