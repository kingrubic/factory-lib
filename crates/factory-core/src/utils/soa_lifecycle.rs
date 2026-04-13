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
use factory_types::{DenseId, TICK_NEVER, Ticks};

// =============================================================================
// WidthToUsize — portable u16/u32 → usize conversion
// =============================================================================

/// Converts an ID width integer to `usize`.
///
/// `Into<usize>` doesn't hold for `u32` on 32-bit platforms (since `From<u32>`
/// is not implemented for `usize` there). This trait provides `as usize` casts
/// which are always valid for the widths we use (u16, u32).
pub trait WidthToUsize {
    fn to_usize(self) -> usize;
}

impl WidthToUsize for u16 {
    #[inline]
    fn to_usize(self) -> usize {
        self as usize
    }
}

impl WidthToUsize for u32 {
    #[inline]
    fn to_usize(self) -> usize {
        self as usize
    }
}

// =============================================================================
// GenerationalId Trait
// =============================================================================

/// Trait for ID types that use generational indexing.
///
/// Generational IDs combine an index with a generation counter to detect
/// stale references after slot reuse. The associated `Width` type determines
/// the storage width for both index and generation (e.g., `u16` for
/// segment-local IDs, `u32` for global IDs).
pub trait GenerationalId: Copy {
    /// The integer width used for index and generation storage.
    type Width: Copy + Eq + std::fmt::Display + WidthToUsize;

    /// Returns the slot index as usize for array indexing.
    fn idx(&self) -> usize;

    /// Returns the generation counter in its native width.
    fn generation(&self) -> Self::Width;

    /// Returns the raw index in its native width (for free list storage).
    fn raw_index(&self) -> Self::Width;

    /// Creates an ID from index and generation.
    fn from_parts(index: Self::Width, generation: Self::Width) -> Self;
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
    ///
    /// Post-#89: the bound is `DenseId` (index-only). Legacy generational ids
    /// still implement this via `impl_generational_id!`, which also emits a
    /// `DenseId` impl. Narrow `define_simple_id!` ids satisfy it directly.
    type Id: DenseId;

    /// The integer width used for generation counters and free-list storage.
    ///
    /// Segment-local containers use `u16`; world-level power containers use
    /// `u32`. Post-migration narrow-id containers always use `u16`. This is an
    /// associated type (rather than `<Self::Id as GenerationalId>::Width`) so
    /// that narrow ids that don't implement `GenerationalId` can still supply a
    /// width.
    type Width: Copy + Eq + std::fmt::Display + WidthToUsize;

    /// Returns the is_alive bitmap.
    fn is_alive(&self) -> &PackedBitmap;

    /// Returns mutable access to the is_alive bitmap.
    fn is_alive_mut(&mut self) -> &mut PackedBitmap;

    /// Returns the generation counters.
    fn generations(&self) -> &[Self::Width];

    /// Returns mutable access to the generation counters.
    fn generations_mut(&mut self) -> &mut Vec<Self::Width>;

    /// Returns the dead count.
    fn dead_count(&self) -> usize;

    /// Sets the dead count.
    fn set_dead_count(&mut self, count: usize);

    /// Returns the free list.
    fn free_list(&self) -> &[Self::Width];

    /// Returns mutable access to the free list.
    fn free_list_mut(&mut self) -> &mut Vec<Self::Width>;

    /// Returns whether `stored` matches the generation embedded in `id`.
    ///
    /// Narrow ids have no generation; the default returns `true` (pure liveness
    /// check). Legacy generational containers override this via the macro to
    /// compare against `id.generation()`.
    #[inline]
    fn compare_generation(_id: Self::Id, _stored: Self::Width) -> bool {
        true
    }

    /// Converts an id into the width used by `free_list`.
    ///
    /// Emitted per-impl by `impl_tombstoned_arrays!` because the legal cast
    /// differs between legacy (`id.raw_index()`) and narrow (`id.to_index() as
    /// Width`) shapes.
    fn id_to_width(id: Self::Id) -> Self::Width;

    // === Default Implementations ===

    /// Returns whether an ID is valid (alive with matching generation).
    ///
    /// An ID is valid if:
    /// 1. The index is within bounds
    /// 2. The slot is marked alive
    /// 3. `compare_generation` returns true (always true for narrow ids)
    #[inline]
    fn is_valid(&self, id: Self::Id) -> bool {
        let idx = id.to_index();
        if idx >= self.generations().len() {
            return false;
        }
        self.is_alive().get(idx) && Self::compare_generation(id, self.generations()[idx])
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
        let idx = id.to_index();
        self.is_alive_mut().clear_bit(idx);
        self.set_dead_count(self.dead_count() + 1);
        self.free_list_mut().push(Self::id_to_width(id));
        true
    }

    /// Returns the number of alive entries.
    #[inline]
    fn alive_count(&self) -> usize {
        self.generations().len().saturating_sub(self.dead_count())
    }

    /// Checks tombstone invariants shared by all SoA types.
    ///
    /// Verifies:
    /// 1. Generation array length matches `array_len`
    /// 2. Bitmap capacity is sufficient
    /// 3. Free list indices are in bounds and point to dead slots
    /// 4. Alive count (bitmap set bits) matches `array_len - dead_count`
    ///
    /// Callers should check type-specific parallel array lengths and per-alive
    /// invariants separately.
    #[cfg(feature = "sanity-check")]
    fn sanity_check_tombstone_invariants(&self, array_len: usize) {
        debug_assert_eq!(self.generations().len(), array_len);
        debug_assert!(self.is_alive().len() >= array_len);

        for &idx in self.free_list() {
            let i = idx.to_usize();
            debug_assert!(
                i < array_len,
                "free_list index {} out of bounds (len={})",
                idx,
                array_len
            );
            debug_assert!(!self.is_alive().get(i), "free_list index {} is alive", idx);
        }

        let actual_alive = self.is_alive().iter_set_bits().count();
        let expected_alive = array_len - self.dead_count();
        debug_assert_eq!(actual_alive, expected_alive);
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
            .get(id.to_index())
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Schedules a wake at the given tick.
    /// If already scheduled for an earlier tick, keeps the earlier wake.
    #[inline]
    fn wake(&mut self, id: Self::Id, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick_slice_mut().get_mut(id.to_index())
            && *slot > tick
        {
            *slot = tick;
        }
    }

    /// Clears a scheduled wake for an ID.
    #[inline]
    fn clear_scheduled_wake(&mut self, id: Self::Id) {
        if let Some(slot) = self.wake_at_tick_slice_mut().get_mut(id.to_index()) {
            *slot = TICK_NEVER;
        }
    }

    /// Returns disjoint borrows for single-pass drain_due iteration.
    ///
    /// Implementors return `(&PackedBitmap, &[Width], &mut [Ticks])` giving
    /// simultaneous read access to alive bitmap and generations, plus write
    /// access to wake_at_tick for clearing one-shot wakes.
    fn drain_due_parts(&mut self) -> (&PackedBitmap, &[Self::Width], &mut [Ticks]);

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

use super::soa_macros::impl_generational_id;

// Segment-local IDs (u16)
impl_generational_id!(factory_types::FactoryId, u16);
impl_generational_id!(factory_types::BeltId, u16);
impl_generational_id!(factory_types::RouterId, u16);
// StorageId is narrow (u16-only) post-#77; it implements `DenseId` directly
// via `define_simple_id!` in factory-types. `StorageArrays` uses the narrow
// arm of `impl_tombstoned_arrays!` instead of a `GenerationalId` impl.
impl_generational_id!(crate::logistics::ConnectionBufferId, u16);
impl_generational_id!(factory_types::PowerConsumerId, u16);

// Global power IDs (stay u32)
impl_generational_id!(factory_types::EnergyBufferId, u32);
impl_generational_id!(factory_types::PassiveConsumerId, u32);
impl_generational_id!(factory_types::ActivePowerBufferId, u32);
impl_generational_id!(factory_types::PassiveGeneratorId, u32);
impl_generational_id!(factory_types::CyclicGeneratorId, u32);

// Segment-local fluid IDs (already u16)
impl_generational_id!(factory_types::FluidTankId, u16);
impl_generational_id!(factory_types::PassiveFluidSourceId, u16);
impl_generational_id!(factory_types::FluidConsumerId, u16);
impl_generational_id!(factory_types::FluidProducerId, u16);
