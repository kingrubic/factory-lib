//! Common traits for SoA (Structure-of-Arrays) lifecycle management.
//!
//! This module provides traits to eliminate duplication across SoA types like
//! `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, and `ConnectionBufferArrays`.
//!
//! # Traits
//!
//! - [`GenerationalId`]: ID types with index and generation (for ABA protection)
//! - [`TombstonedArrays`]: Arrays supporting tombstone-based removal with generational IDs
//! - [`WakeableArrays`]: Arrays supporting wake/sleep scheduling
//!
//! # Design
//!
//! Implementors should use `#[inline]` on their trait method implementations to
//! ensure zero-overhead abstraction. The default implementations compile to the
//! same code as hand-written methods when accessors are inlined.

use crate::utils::PackedBitmap;
use factory_types::{TICK_NEVER, Ticks};

// =============================================================================
// GenerationalId Trait
// =============================================================================

/// Trait for ID types that use generational indexing.
///
/// Generational IDs combine an index with a generation counter to detect
/// stale references after slot reuse.
pub trait GenerationalId: Copy {
    /// Returns the slot index as usize for array indexing.
    fn idx(&self) -> usize;

    /// Returns the generation counter.
    fn generation(&self) -> u32;

    /// Creates an ID from index and generation.
    fn from_parts(index: u32, generation: u32) -> Self;
}

// =============================================================================
// TombstonedArrays Trait
// =============================================================================

/// Trait for SoA arrays that support tombstone-based removal with generational IDs.
///
/// Tombstoning allows O(1) removal while preserving indices for other live entries.
/// Removed slots are marked dead and added to a free list for reuse.
///
/// # Required Methods
///
/// Implementors must provide accessors to the underlying storage:
/// - `is_alive()` / `is_alive_mut()`: Bitmap tracking live slots
/// - `generations()` / `generations_mut()`: Generation counters per slot
/// - `dead_count()` / `set_dead_count()`: Count of tombstoned slots
/// - `free_list_mut()`: Free list for slot reuse
///
/// # Default Implementations
///
/// - `is_valid()`: Check if an ID refers to a live slot with matching generation
/// - `mark_removed()`: Mark a slot as dead (caller handles custom cleanup first)
pub trait TombstonedArrays {
    /// The ID type for this array (e.g., `FactoryId`, `BeltId`).
    type Id: GenerationalId;

    /// Returns the is_alive bitmap.
    fn is_alive(&self) -> &PackedBitmap;

    /// Returns mutable access to the is_alive bitmap.
    fn is_alive_mut(&mut self) -> &mut PackedBitmap;

    /// Returns the generation counters.
    fn generations(&self) -> &[u32];

    /// Returns mutable access to the generation counters.
    fn generations_mut(&mut self) -> &mut Vec<u32>;

    /// Returns the dead count.
    fn dead_count(&self) -> usize;

    /// Sets the dead count.
    fn set_dead_count(&mut self, count: usize);

    /// Returns mutable access to the free list.
    fn free_list_mut(&mut self) -> &mut Vec<u32>;

    // === Default Implementations ===

    /// Returns whether an ID is valid (alive with matching generation).
    ///
    /// An ID is valid if:
    /// 1. The index is within bounds
    /// 2. The slot is marked alive
    /// 3. The generation matches
    #[inline]
    fn is_valid(&self, id: Self::Id) -> bool {
        let idx = id.idx();
        if idx >= self.generations().len() {
            return false;
        }
        self.is_alive().get(idx) && self.generations()[idx] == id.generation()
    }

    /// Marks a slot as removed (tombstoned).
    ///
    /// This performs the common tombstone bookkeeping:
    /// - Clears the alive bit
    /// - Increments the dead count
    /// - Adds the index to the free list
    ///
    /// **Important:** Callers should perform any custom cleanup (e.g., clearing
    /// connection lists, collecting buffer IDs) *before* calling this method.
    ///
    /// Returns `true` if the slot was marked removed, `false` if the ID was invalid.
    #[inline]
    fn mark_removed(&mut self, id: Self::Id) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive_mut().clear_bit(idx);
        self.set_dead_count(self.dead_count() + 1);
        self.free_list_mut().push(idx as u32);
        true
    }

    /// Returns the number of alive entries.
    #[inline]
    fn alive_count(&self) -> usize {
        self.generations().len().saturating_sub(self.dead_count())
    }
}

// =============================================================================
// WakeableArrays Trait
// =============================================================================

/// Trait for SoA arrays that support wake/sleep scheduling.
///
/// Components using this trait can be scheduled to wake at specific ticks.
/// A wake is "one-shot" - it fires once and must be re-scheduled.
///
/// # Required Methods
///
/// Implementors must provide accessors to the wake_at_tick array.
///
/// # Default Implementations
///
/// - `get_wake_at_tick()`: Get the scheduled wake tick for an ID
/// - `wake()`: Schedule a wake (keeps earlier wake if already scheduled)
/// - `clear_scheduled_wake()`: Cancel a scheduled wake
/// - `drain_due()`: Collect all IDs due to wake at the current tick
pub trait WakeableArrays: TombstonedArrays {
    /// Returns the wake_at_tick array.
    fn wake_at_tick_slice(&self) -> &[Ticks];

    /// Returns mutable access to the wake_at_tick array.
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks];

    // === Default Implementations ===

    /// Returns the wake_at_tick for an ID.
    /// Returns `TICK_NEVER` if no wake is scheduled or ID is invalid.
    #[inline]
    fn get_wake_at_tick(&self, id: Self::Id) -> Ticks {
        self.wake_at_tick_slice()
            .get(id.idx())
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Schedules a wake at the given tick.
    /// If already scheduled for an earlier tick, keeps the earlier wake.
    #[inline]
    fn wake(&mut self, id: Self::Id, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick_slice_mut().get_mut(id.idx())
            && *slot > tick
        {
            *slot = tick;
        }
    }

    /// Clears a scheduled wake for an ID.
    #[inline]
    fn clear_scheduled_wake(&mut self, id: Self::Id) {
        if let Some(slot) = self.wake_at_tick_slice_mut().get_mut(id.idx()) {
            *slot = TICK_NEVER;
        }
    }

    /// Returns disjoint borrows for single-pass drain_due iteration.
    ///
    /// Implementors return `(&PackedBitmap, &[u32], &mut [Ticks])` giving
    /// simultaneous read access to alive bitmap and generations, plus write
    /// access to wake_at_tick for clearing one-shot wakes.
    fn drain_due_parts(&mut self) -> (&PackedBitmap, &[u32], &mut [Ticks]);

    /// Drains entities that are due to run at the current tick into a bitmap.
    ///
    /// Sets bits in `target` for IDs where `wake_at_tick <= current_tick`.
    /// Clears the wake (one-shot) for drained IDs.
    ///
    /// Uses bitmap-accelerated scan to skip dead slots efficiently.
    /// Zero allocation: bits are set directly on a pre-allocated bitmap.
    fn drain_due_into(&mut self, current_tick: Ticks, target: &mut PackedBitmap) {
        let (alive, _generations, wake_ticks) = self.drain_due_parts();
        for idx in alive.iter_set_bits() {
            if wake_ticks[idx] <= current_tick {
                wake_ticks[idx] = TICK_NEVER;
                target.set(idx);
            }
        }
    }
}

// =============================================================================
// GenerationalId implementations for ID types
// =============================================================================

impl GenerationalId for factory_types::FactoryId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::RouterId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::BeltId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for crate::logistics::ConnectionBufferId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self::new(index, generation)
    }
}

impl GenerationalId for factory_types::EnergyBufferId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::PassiveConsumerId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::ActivePowerBufferId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::PassiveGeneratorId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

impl GenerationalId for factory_types::CyclicGeneratorId {
    #[inline]
    fn idx(&self) -> usize {
        self.index as usize
    }

    #[inline]
    fn generation(&self) -> u32 {
        self.generation
    }

    #[inline]
    fn from_parts(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}
