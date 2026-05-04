//! Factory and storage query/mutation APIs for Segment.
//!
//! Contains methods for querying and modifying factories, storages, and their
//! connection buffers. Includes recipe management, buffer push/pull, and
//! storage slot operations.

use crate::logistics::BeltSleepArrays;
use crate::logistics::buffer::{BufferRef, BufferSlotInfo};
use crate::logistics::{ObservedStorageState, SlotLimitConfigRegistry, Storage, StorageArrays};
use crate::production::FactoryArrays;
use crate::production::factory::{
    BufferParams, BufferResizeResult, FactoryBufferConfig, FactoryBufferInfo, FactoryConfig,
    FactoryStatus, FluidBufferResizeResult, Recipe, RecipeChangeError, SetRecipeResult,
};
use crate::utils::{CacheTracking, TombstonedArrays, WakeableArrays};
use crate::world::graph::GraphEdge;
use factory_types::ConnectionBufferId;
use factory_types::Ticks;
use factory_types::{CompactFluidVolume, FactoryId, PowerNetworkId, SlotLimitConfigId, StorageId};

use super::Segment;

impl Segment {
    // =========================================================================
    // Storage Query and Mutation APIs
    // =========================================================================

    /// Returns a reference to the storages in this segment.
    ///
    /// The returned slice is the raw backing `Vec<Storage>` inside
    /// `StorageArrays`. It may include tombstoned slots; callers that care
    /// about liveness should go through [`Self::storage_info`] or
    /// [`Self::storage_arrays`].
    pub fn storages(&self) -> &[Storage] {
        self.storages.items()
    }

    /// Returns a reference to the segment's `StorageArrays` container.
    pub fn storage_arrays(&self) -> &StorageArrays {
        &self.storages
    }

    /// Adds a storage container to the segment.
    ///
    /// Returns the StorageId for the newly added storage.
    /// This marks the execution order as dirty.
    pub(in crate::world) fn add_storage(&mut self, storage: Storage) -> StorageId {
        let id = self.storages.add(storage);
        self.order_dirty = true;
        id
    }

    /// Returns observed storage state including raw slot contents.
    ///
    /// Returns `None` if the storage ID is invalid (out of range or
    /// tombstoned).
    pub fn storage_info(&self, storage_id: StorageId) -> Option<ObservedStorageState> {
        self.storages.get(storage_id).map(|s| s.observe(storage_id))
    }

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage_id: StorageId) -> Option<SlotLimitConfigId> {
        self.storages
            .get(storage_id)
            .map(|s| s.slot_limit_config_id())
    }

    // =========================================================================
    // Factory Buffer Query APIs
    // =========================================================================

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Each slot includes the buffer ID, item filter, current contents, and capacity.
    /// Buffer ordering matches recipe slot ordering.
    ///
    /// Returns `None` if the factory doesn't exist.
    pub fn factory_buffer_info(
        &self,
        factory_id: FactoryId,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Option<FactoryBufferInfo> {
        self.factory_arrays
            .buffer_info(factory_id, &self.connection_buffers, slot_limit_registry)
    }

    /// Allocation-reusing variant of [`Self::factory_buffer_info`]
    /// that refills `out` instead of allocating a new
    /// `FactoryBufferInfo`. See
    /// [`crate::production::FactoryArrays::buffer_info_into`].
    pub fn factory_buffer_info_into(
        &self,
        factory_id: FactoryId,
        slot_limit_registry: &SlotLimitConfigRegistry,
        out: &mut FactoryBufferInfo,
    ) -> bool {
        self.factory_arrays.buffer_info_into(
            factory_id,
            &self.connection_buffers,
            slot_limit_registry,
            out,
        )
    }

    /// Returns [`BufferSlotInfo`] for a single connection buffer by its raw ID.
    ///
    /// Works for both input and output item buffers. Returns `None` for
    /// invalid IDs or stack buffers (which belong to routers, not factories).
    pub fn buffer_slot_info(
        &self,
        buffer_id: ConnectionBufferId,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Option<BufferSlotInfo> {
        let buf = self.connection_buffers.get(buffer_id)?;
        let config_id = buf.slot_limit_config_id()?;
        let config = slot_limit_registry.get(config_id);
        buf.item_slot_info(config)
    }

    /// Returns the current status of a factory.
    ///
    /// Useful for diagnostics and UI display to show what a factory is doing.
    /// Returns `None` if the factory ID is invalid.
    pub fn factory_status(
        &self,
        factory_id: FactoryId,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Option<FactoryStatus> {
        if !self.factory_arrays.is_valid(factory_id) {
            return None;
        }

        // Check no-recipe first - factory is completely idle
        if let Some(config) = self.factory_arrays.config(factory_id)
            && config.is_no_recipe()
        {
            return Some(FactoryStatus::NoRecipe);
        }

        // Check power first
        let satisfaction = self.factory_satisfaction(factory_id);
        if satisfaction == 0 {
            return Some(FactoryStatus::NoPower);
        }

        // Check mid-cycle
        let remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        if remaining > 0 {
            return Some(FactoryStatus::InCycle);
        }

        let slot_limit_config =
            slot_limit_registry.get(self.factory_arrays.slot_limit_config_id(factory_id));

        // Check I/O using existing classification logic
        if !self.factory_arrays.can_start_cycle_from_config(
            factory_id,
            &self.connection_buffers,
            slot_limit_registry,
        ) {
            // Determine if input or output is the issue
            let output_bufs: Vec<_> = self
                .factory_arrays
                .output_buffer_ids(factory_id)
                .iter()
                .filter_map(|&id| self.connection_buffers.get(id)?.as_output_item())
                .collect();
            let outputs_full = !output_bufs.is_empty()
                && output_bufs.iter().all(|buf| {
                    let limit = buf.item_limit(slot_limit_config);
                    limit > 0 && buf.buffered_item_count() >= limit
                });
            if outputs_full {
                return Some(FactoryStatus::OutputsFull);
            }
            return Some(FactoryStatus::WaitingForInputs);
        }

        Some(FactoryStatus::Ready)
    }

    /// Returns the tick at which the factory's hot SoA fields
    /// (`remaining_ticks_in_cycle`, etc.) were last updated by execution.
    /// Lazy-eval invariant: the SoA value is the live value at
    /// `last_computed_tick`, not at `current_tick`. Renderer caches use
    /// this to fast-forward `remaining_ticks_in_cycle` from
    /// `last_computed_tick` to the sync time, so a sleeping mid-cycle
    /// factory mutated mid-tick (e.g. via `RecipeOp::ResizeFluid`)
    /// doesn't get a stale `remaining_at_sync` written.
    /// Returns `None` if the id is invalid.
    pub fn factory_last_computed_tick(&self, factory_id: FactoryId) -> Option<Ticks> {
        if !self.factory_arrays.is_valid(factory_id) {
            return None;
        }
        Some(self.factory_arrays.last_computed_tick(factory_id))
    }

    // =========================================================================
    // Factory Arrays Accessors
    // =========================================================================

    /// Returns a reference to the segment's factory arrays (SoA execution state).
    pub fn factory_arrays(&self) -> &FactoryArrays {
        &self.factory_arrays
    }

    /// Sets the power network ID for a factory.
    ///
    /// Used by `SegmentBuilder::build_with_world` and `Universe::add_segment`
    /// to resolve network IDs after segment construction.
    pub(crate) fn set_factory_network(
        &mut self,
        factory_id: FactoryId,
        network_id: Option<PowerNetworkId>,
    ) {
        self.factory_arrays
            .set_factory_network(factory_id, network_id);
    }

    // =========================================================================
    // Factory Creation and Recipe Management
    // =========================================================================

    /// Adds a factory with pre-allocated buffers based on recipe requirements.
    ///
    /// Factories own their internal buffers. This method allocates input buffers
    /// based on `input_requirements.len()` and output buffers based on
    /// `output_products.len()` in the config.
    ///
    /// # Arguments
    /// * `config` - Factory configuration (inputs, outputs, power)
    /// * `ticks_per_cycle` - Duration of one production cycle
    /// * `buffer_config` - Buffer capacity settings
    ///
    /// # Returns
    /// The `FactoryId` of the newly created factory.
    pub(in crate::world) fn add_factory_with_buffers(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: u16,
        buffer_config: FactoryBufferConfig,
    ) -> FactoryId {
        let id = self.factory_arrays.add_with_buffers(
            config,
            ticks_per_cycle,
            buffer_config,
            &mut self.connection_buffers,
        );
        // Clear stale bits in case this slot was reused from a tombstoned factory.
        if self.emission_pending.len() < self.factory_arrays.len() {
            self.emission_pending.resize(self.factory_arrays.len());
        }
        if self.fluid_production_reported.len() < self.factory_arrays.len() {
            self.fluid_production_reported
                .resize(self.factory_arrays.len());
        }
        self.emission_pending.clear_bit(id.idx());
        self.fluid_production_reported.clear_bit(id.idx());
        id
    }

    /// Resizes factory buffers to the target counts.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking
    /// (displacing items), appends new buffers when growing.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub(in crate::world) fn resize_factory_buffers(
        &mut self,
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
        buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError> {
        self.factory_arrays.resize_buffers(
            id,
            target_inputs,
            target_outputs,
            &mut self.connection_buffers,
            buffer_params,
        )
    }

    /// Resizes a factory's fluid consumer and producer buffers.
    ///
    /// Mirrors `resize_factory_buffers` for fluid buffers. Independent of recipe.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub(in crate::world) fn resize_fluid_buffers(
        &mut self,
        id: FactoryId,
        target_consumers: usize,
        target_producers: usize,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    ) -> Result<FluidBufferResizeResult, RecipeChangeError> {
        self.factory_arrays.resize_fluid_buffers(
            id,
            target_consumers,
            target_producers,
            &mut self.fluid_buffers,
            consumer_capacity,
            producer_capacity,
        )
    }

    /// Sets or changes the recipe on a factory.
    ///
    /// Requires that the factory already has enough input/output buffers and
    /// fluid consumer/producer buffers (via `resize_factory_buffers` /
    /// `resize_fluid_buffers` or factory creation). Updates buffer filters,
    /// fluid buffer properties, and rebuilds fluid config.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `InsufficientInputBuffers` if not enough input buffers
    /// - `InsufficientOutputBuffers` if not enough output buffers
    /// - `InsufficientFluidConsumerBuffers` if not enough fluid consumer buffers
    /// - `InsufficientFluidProducerBuffers` if not enough fluid producer buffers
    pub(in crate::world) fn set_factory_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
    ) -> Result<SetRecipeResult, RecipeChangeError> {
        let result = self.factory_arrays.set_recipe(
            id,
            recipe,
            ticks_per_cycle,
            &mut self.connection_buffers,
            &mut self.fluid_buffers,
            &self.fluid_delivered,
            self.current_tick,
        )?;
        // Wake upstream belts feeding the factory's input buffers.
        // The recipe change updates buffer filters, so belts that were
        // sleeping due to filter rejection may now be able to drain.
        let input_ids = self.factory_arrays.input_buffer_ids(id);
        if !input_ids.is_empty() {
            let next_tick = self.current_tick + 1;
            Self::wake_belts_feeding_buffers_into(
                &self.graph_edges,
                &mut self.belt_sleep_arrays,
                &mut self.cache_tracking,
                input_ids,
                next_tick,
            );
        }
        Ok(result)
    }

    /// Clears a factory's recipe, returning it to the no-recipe (idle) state.
    ///
    /// Sets all factory buffers to reject-all and returns any displaced items.
    /// Buffers themselves are preserved. Use `resize_factory_buffers` separately
    /// to remove them.
    ///
    /// # Errors
    /// - `InvalidFactory` if the factory ID is invalid
    /// - `NoRecipeToChange` if the factory has no recipe
    pub(in crate::world) fn clear_factory_recipe(
        &mut self,
        id: FactoryId,
    ) -> Result<Vec<super::DisplacedStack>, RecipeChangeError> {
        // Collect buffer IDs before clearing (recipe is still available)
        let input_ids: Vec<_> = self.factory_arrays.input_buffer_ids(id).to_vec();
        let output_ids: Vec<_> = self.factory_arrays.output_buffer_ids(id).to_vec();

        self.factory_arrays.clear_recipe(id)?;

        // Set all buffers to reject-all and collect displaced items
        let mut displaced = Vec::new();
        for &buf_id in input_ids.iter().chain(output_ids.iter()) {
            if let Some(buf) = self.connection_buffers.get_mut(buf_id)
                && let Some(stack) = buf.set_reject_all()
            {
                displaced.push(super::DisplacedStack {
                    item_type: stack.item_type,
                    count: stack.item_count,
                    buffer_id: buf_id,
                });
            }
        }

        // Wake upstream belts so they observe the filter change.
        // The to_vec() above is unavoidable here: the buffer ID slice must
        // outlive `clear_recipe`'s `&mut self.factory_arrays`. Cold path,
        // typically a handful of u16s.
        if !input_ids.is_empty() {
            let next_tick = self.current_tick + 1;
            Self::wake_belts_feeding_buffers_into(
                &self.graph_edges,
                &mut self.belt_sleep_arrays,
                &mut self.cache_tracking,
                &input_ids,
                next_tick,
            );
        }

        // clear_recipe sets wake_at_tick = TICK_NEVER. Wake the factory once
        // so it appears in the executed bitmap on the next tick and caches sync.
        // The execution loop skips NoRecipe factories (batch_exec.rs:605),
        // so this is a no-op beyond the cache sync. wake folds in the dirty mark.
        self.factory_arrays
            .wake(id, self.current_tick + 1, Some(&mut self.cache_tracking));
        Ok(displaced)
    }

    /// Wakes belts whose output endpoint feeds into any of the given buffers.
    ///
    /// Used when buffer filters change (via `set_factory_recipe` or `clear_factory_recipe`)
    /// to unblock belts that were sleeping due to filter rejection.
    ///
    /// Takes disjoint borrows so callers can pass a slice borrowed from
    /// `self.factory_arrays` without round-tripping through `to_vec()`.
    /// `cache_tracking` is threaded so the wake folds in the cache mark.
    fn wake_belts_feeding_buffers_into(
        graph_edges: &[GraphEdge],
        belt_sleep_arrays: &mut BeltSleepArrays,
        cache_tracking: &mut CacheTracking,
        buffer_ids: &[ConnectionBufferId],
        next_tick: Ticks,
    ) {
        for edge in graph_edges {
            if let Some(ref to) = edge.to
                && let BufferRef::Buffer(buf_id) = to.buffer
                && buffer_ids.contains(&buf_id)
            {
                belt_sleep_arrays.wake(edge.belt, next_tick, Some(cache_tracking));
            }
        }
    }
}
