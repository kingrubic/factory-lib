//! Factory and storage query/mutation APIs for Segment.
//!
//! Contains methods for querying and modifying factories, storages, and their
//! connection buffers. Includes recipe management, buffer push/pull, and
//! storage slot operations.

use crate::logistics::buffer::{BufferRef, BufferSlotInfo, ConnectionBuffer, ConnectionBufferId};
use crate::logistics::config::SlotLimitConfig;
use crate::logistics::{
    MultiStack, ObservedStorageState, SlotLimitConfigRegistry, Stack, Storage, StorageMode,
};
use crate::production::FactoryArrays;
use crate::production::factory::{
    BufferParams, BufferResizeResult, FactoryBufferConfig, FactoryBufferInfo, FactoryBufferPort,
    FactoryConfig, FactoryStatus, FluidBufferResizeResult, Recipe, RecipeChangeError,
    SetRecipeResult,
};
use crate::utils::{TombstonedArrays, WakeableArrays};
use factory_types::{CompactFluidVolume, FactoryId, SlotLimitConfigId, StorageId};

use super::Segment;

impl Segment {
    // =========================================================================
    // Storage Query and Mutation APIs
    // =========================================================================

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        &self.storages
    }

    /// Adds a storage container to the segment.
    ///
    /// Returns the StorageId for the newly added storage.
    /// This marks the execution order as dirty.
    pub fn add_storage(&mut self, storage: Storage) -> StorageId {
        let id = StorageId::new(self.storages.len() as u32, 0);
        self.storages.push(storage);
        self.order_dirty = true;
        id
    }

    /// Returns observed storage state including raw slot contents.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_info(&self, storage_id: StorageId) -> Option<ObservedStorageState> {
        self.storages
            .get(storage_id.idx())
            .map(|s| s.observe(storage_id))
    }

    /// Places a stack at a specific slot index, returning any displaced or overflow stack.
    ///
    /// Same-type merges up to stack limit; different-type swaps; appends to empty slots.
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_set_slot(
        &mut self,
        storage_id: StorageId,
        index: usize,
        stack: Stack,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_empty = storage.is_empty();
        let was_full = storage.is_full();
        let result = storage.set_slot(index, stack, config);
        if was_empty && !storage.is_empty() {
            storage.set_became_non_empty();
        }
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Removes and returns the stack at a specific slot index.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns outer `None` if the storage ID is out of range.
    /// Returns inner `None` if the slot index is empty.
    pub fn storage_take_slot(
        &mut self,
        storage_id: StorageId,
        index: usize,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let was_full = storage.is_full();
        let result = storage.take_slot(index);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Sets the extraction mode (FIFO or LIFO) for a storage.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn set_storage_mode(&mut self, storage_id: StorageId, mode: StorageMode) -> Option<()> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        storage.set_mode(mode);
        Some(())
    }

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage_id: StorageId) -> Option<SlotLimitConfigId> {
        self.storages
            .get(storage_id.idx())
            .map(|s| s.slot_limit_config_id())
    }

    /// Sets the slot limit config ID for a storage (e.g., for tier upgrades).
    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage_id: StorageId,
        config_id: SlotLimitConfigId,
    ) -> Option<()> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        storage.set_slot_limit_config_id(config_id);
        Some(())
    }

    /// Moves a stack from one slot to another within a storage.
    ///
    /// Same-type merges (overflow stays at source), different-type swaps, moves to empty.
    /// A full merge frees a slot, so we set `became_non_full` if the storage was full.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_move_stack(
        &mut self,
        storage_id: StorageId,
        from: usize,
        to: usize,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_full = storage.is_full();
        let result = storage.move_stack(from, to, config);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    /// Splits items from one slot into another within a storage.
    ///
    /// Fails silently if: from is empty, count >= from.item_count, to has different type.
    /// Merges into same-type target up to stack limit.
    /// No transition flags — this is a rearrangement, not an item count change.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_split_stack(
        &mut self,
        storage_id: StorageId,
        from: usize,
        count: u16,
        to: usize,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Option<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        Some(storage.split_stack(from, count, to, config))
    }

    /// Pushes multiple stacks into storage. Returns any stacks that could not fit.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_push_stacks(
        &mut self,
        storage_id: StorageId,
        stacks: &[Stack],
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Vec<Stack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let config = registry.get(storage.slot_limit_config_id());
        let was_empty = storage.is_empty();
        let result = storage.push_stacks(stacks, config);
        if was_empty && !storage.is_empty() {
            storage.set_became_non_empty();
        }
        Some(result)
    }

    /// Pulls items from storage as stacks.
    ///
    /// Handles transition flags for wake propagation on the next tick.
    ///
    /// Returns `None` if the storage ID is out of range.
    pub fn storage_pull(
        &mut self,
        storage_id: StorageId,
        max_stacks: u32,
        stack_size: u16,
    ) -> Option<Vec<MultiStack>> {
        let storage = self.storages.get_mut(storage_id.idx())?;
        let was_full = storage.is_full();
        let result = storage.pull(max_stacks, stack_size);
        if was_full && !storage.is_full() {
            storage.set_became_non_full();
        }
        Some(result)
    }

    // =========================================================================
    // Factory Buffer Query and Mutation APIs
    // =========================================================================

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Each slot includes the buffer ID, item filter, current contents, and capacity.
    /// Buffer ordering matches recipe slot ordering.
    ///
    /// Returns `None` if the factory doesn't exist.
    pub fn factory_buffer_info(&self, factory_id: FactoryId) -> Option<FactoryBufferInfo> {
        self.factory_arrays
            .buffer_info(factory_id, &self.connection_buffers)
    }

    /// Returns [`BufferSlotInfo`] for a single connection buffer by its raw ID.
    ///
    /// Works for both input and output item buffers. Returns `None` for
    /// invalid IDs or stack buffers (which belong to routers, not factories).
    pub fn buffer_slot_info(&self, buffer_id: ConnectionBufferId) -> Option<BufferSlotInfo> {
        self.connection_buffers.get(buffer_id)?.item_slot_info()
    }

    /// Returns the current status of a factory.
    ///
    /// Useful for diagnostics and UI display to show what a factory is doing.
    /// Returns `None` if the factory ID is invalid.
    pub fn factory_status(&self, factory_id: FactoryId) -> Option<FactoryStatus> {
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

        // Check I/O using existing classification logic
        if !self
            .factory_arrays
            .can_start_cycle_from_config(factory_id, &self.connection_buffers)
        {
            // Determine if input or output is the issue
            let output_bufs: Vec<_> = self
                .factory_arrays
                .output_buffer_ids(factory_id)
                .iter()
                .filter_map(|&id| self.connection_buffers.get(id)?.as_output_item())
                .collect();
            let outputs_full = !output_bufs.is_empty()
                && output_bufs.iter().all(|buf| {
                    buf.item_limit() > 0 && buf.buffered_item_count() >= buf.item_limit()
                });
            if outputs_full {
                return Some(FactoryStatus::OutputsFull);
            }
            return Some(FactoryStatus::WaitingForInputs);
        }

        Some(FactoryStatus::Ready)
    }

    /// Pushes a stack into a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Respects the buffer's item filter — returns the full item count as leftover
    /// if the filter rejects the item type. Wakes the factory on the next tick so it
    /// can re-evaluate whether to start a cycle.
    ///
    /// Returns the number of items that could **not** fit (0 = fully accepted).
    /// Returns `None` if the factory doesn't exist or the port index is out of range.
    pub fn factory_buffer_push(
        &mut self,
        factory_id: FactoryId,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Option<u16> {
        let buffer_id = self.factory_arrays.resolve_buffer_port(factory_id, port)?;
        let buf = self.connection_buffers.get_mut(buffer_id)?;
        let leftover = match buf {
            ConnectionBuffer::InputItem(b) => b.inc_item_count(stack.item_type, stack.item_count),
            ConnectionBuffer::OutputItem(b) => b.inc_item_count(stack.item_type, stack.item_count),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return None,
        };
        self.factory_arrays.wake(factory_id, self.current_tick + 1);
        Some(leftover)
    }

    /// Pulls items from a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index),
    /// which matches recipe slot ordering.
    ///
    /// Returns the pulled `Stack`, or `None` (inner) if the buffer is empty.
    /// Returns `None` (outer) if the factory doesn't exist or the port index is out of range.
    ///
    /// Wakes the factory on the next tick so it can re-evaluate its state.
    pub fn factory_buffer_pull(
        &mut self,
        factory_id: FactoryId,
        port: FactoryBufferPort,
        count: u16,
    ) -> Option<Option<Stack>> {
        let buffer_id = self.factory_arrays.resolve_buffer_port(factory_id, port)?;
        let buf = self.connection_buffers.get_mut(buffer_id)?;
        let item_type = match buf {
            ConnectionBuffer::InputItem(b) => b.current_item_type(),
            ConnectionBuffer::OutputItem(b) => b.current_item_type(),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return None,
        };
        let Some(item_type) = item_type else {
            return Some(None);
        };
        let leftover = match buf {
            ConnectionBuffer::InputItem(b) => b.dec_item_count(count),
            ConnectionBuffer::OutputItem(b) => b.dec_item_count(count),
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => unreachable!(),
        };
        let pulled = count - leftover;
        if pulled == 0 {
            return Some(None);
        }
        self.factory_arrays.wake(factory_id, self.current_tick + 1);
        Some(Some(Stack::new(item_type, pulled)))
    }

    // =========================================================================
    // Factory Arrays Accessors
    // =========================================================================

    /// Returns a reference to the segment's factory arrays (SoA execution state).
    pub fn factory_arrays(&self) -> &FactoryArrays {
        &self.factory_arrays
    }

    /// Returns a mutable reference to the segment's factory arrays.
    pub fn factory_arrays_mut(&mut self) -> &mut FactoryArrays {
        &mut self.factory_arrays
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
    pub fn add_factory_with_buffers(
        &mut self,
        config: FactoryConfig,
        ticks_per_cycle: u16,
        buffer_config: FactoryBufferConfig,
        slot_limit_config: &SlotLimitConfig,
    ) -> FactoryId {
        self.factory_arrays.add_with_buffers(
            config,
            ticks_per_cycle,
            buffer_config,
            slot_limit_config,
            &mut self.connection_buffers,
        )
    }

    /// Resizes factory buffers to the target counts.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking
    /// (displacing items), appends new buffers when growing.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub fn resize_factory_buffers(
        &mut self,
        id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
        slot_limit_config: &SlotLimitConfig,
        buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError> {
        self.factory_arrays.resize_buffers(
            id,
            target_inputs,
            target_outputs,
            &mut self.connection_buffers,
            slot_limit_config,
            buffer_params,
        )
    }

    /// Resizes a factory's fluid consumer and producer buffers.
    ///
    /// Mirrors `resize_factory_buffers` for fluid buffers. Independent of recipe.
    ///
    /// # Errors
    /// Returns `RecipeChangeError::InvalidFactory` if the factory ID is invalid.
    pub fn resize_fluid_buffers(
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
    pub fn set_factory_recipe(
        &mut self,
        id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> Result<SetRecipeResult, RecipeChangeError> {
        let slot_limit_config =
            slot_limit_registry.get(self.factory_arrays.slot_limit_config_id(id));
        let result = self.factory_arrays.set_recipe(
            id,
            recipe,
            ticks_per_cycle,
            &mut self.connection_buffers,
            slot_limit_config,
            &mut self.fluid_buffers,
            &self.fluid_delivered,
            self.current_tick,
        )?;
        // Wake upstream belts feeding the factory's input buffers.
        // The recipe change updates buffer filters, so belts that were
        // sleeping due to filter rejection may now be able to drain.
        let input_ids: Vec<ConnectionBufferId> = self.factory_arrays.input_buffer_ids(id).to_vec();
        if !input_ids.is_empty() {
            self.wake_belts_feeding_buffers(&input_ids);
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
    pub fn clear_factory_recipe(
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

        // Wake upstream belts so they observe the filter change
        if !input_ids.is_empty() {
            self.wake_belts_feeding_buffers(&input_ids);
        }

        // clear_recipe sets wake_at_tick = TICK_NEVER. Wake the factory once
        // so it appears in the executed bitmap on the next tick and caches sync.
        // The execution loop skips NoRecipe factories (batch_exec.rs:605),
        // so this is a no-op beyond the cache sync.
        self.factory_arrays.wake(id, self.current_tick + 1);
        Ok(displaced)
    }

    /// Wakes belts whose output endpoint feeds into any of the given buffers.
    ///
    /// Used when buffer filters change (via `set_factory_recipe` or `clear_factory_recipe`)
    /// to unblock belts that were sleeping due to filter rejection.
    fn wake_belts_feeding_buffers(&mut self, buffer_ids: &[ConnectionBufferId]) {
        let next_tick = self.current_tick + 1;
        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let BufferRef::Buffer(buf_id) = to.buffer
                && buffer_ids.contains(&buf_id)
            {
                self.belt_sleep_arrays.wake(edge.belt, next_tick);
            }
        }
    }
}
