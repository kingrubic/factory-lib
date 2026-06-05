//! Common traits for SoA (Structure-of-Arrays) lifecycle management.
//!
//! This module provides traits to eliminate duplication across SoA types like
//! `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, and `ConnectionBufferArrays`.
//!
//! # Traits
//!
//! - [`TombstonedArrays`]: Arrays supporting tombstone-based removal with a
//!   liveness bitmap and a generation sidecar (element type
//!   [`TombstonedArrays::Generation`], `u16` by default; consulted only at
//!   wire ingress, never on internal hot paths).
//! - [`WakeableArrays`]: Arrays supporting wake/sleep scheduling.
//!
//! # Design
//!
//! Implementors should use `#[inline]` on their trait method implementations to
//! ensure zero-overhead abstraction. The default implementations compile to the
//! same code as hand-written methods when accessors are inlined.
//!
//! # Atomicity contract for lifecycle mutators
//!
//! Every method that mutates container lifetime state — `add` / `insert` /
//! `allocate` / `remove` / `tombstone` / anything that transitions a slot
//! between alive and dead — MUST touch all of these fields in a single function
//! body:
//!
//! - `is_alive` (the liveness bitmap)
//! - `free_list` (min-first freed-slot set)
//! - `generations` (generation sidecar)
//! - `dead_count`
//! - `wake_at_tick`, for wakeable containers
//!
//! The rules are:
//!
//! - **Allocate (reuse branch):** `pop_first` from `free_list` (min-first),
//!   set the alive bit, `wrapping_add(1)` on `generations[idx]`, decrement
//!   `dead_count`, re-initialize `wake_at_tick[idx]` if wakeable, clear any
//!   parallel data columns belonging to the slot.
//! - **Allocate (append branch):** push a new entry to every SoA column, push
//!   `0` to `generations`, resize and set the alive bit, push `TICK_NEVER` (or
//!   the wakeable container's sentinel) to `wake_at_tick`.
//! - **Remove:** clear the alive bit, increment `dead_count`, insert into
//!   `free_list`, reset `wake_at_tick[idx]` to the sentinel if wakeable, and
//!   drop the heap owned by any parallel data column at `idx` (recipes,
//!   storage slot arrays, connection buffers, etc.). Heap clearing matters
//!   for two reasons: (a) `UniverseSnapshot` serializes entire parallel
//!   arrays, so stale payloads in dead slots bloat every save until the
//!   slot is reused; (b) long-lived dead slots would otherwise retain
//!   heap allocations indefinitely. Scalar-only columns (plain integers,
//!   bitmaps, id sidecars) can be left alone — `add` overwrites them on
//!   reuse and they carry no heap. Do **not** bump `generations[idx]` on
//!   remove — the bump happens on the next reuse, so stale wire-reachable
//!   ids still resolve to their old generation until the slot is actually
//!   reused.
//!
//! # Compaction
//!
//! Min-first reuse concentrates live slots at low indices, so trailing dead
//! slots can be reliably reclaimed. [`TombstonedArrays::compact_tail`] drops
//! trailing tombstones from every parallel column: it calls the container's
//! [`truncate_columns`](TombstonedArrays::truncate_columns) hook (which owns
//! the list of parallel SoA Vecs) and itself truncates `generations`,
//! `is_alive`, and the free list. Compaction does **not** renumber live
//! slots, so it never invalidates cached ids and does not need to set
//! `order_dirty`. It is caller-driven; decide per workload when to invoke it.
//!
//! Use [`TombstonedArrays::mark_removed`] for the standard alive-bit / dead-
//! count / free-list bookkeeping. Bespoke `remove` methods that clean up
//! parallel data columns MUST either call `mark_removed` or replicate its
//! field-set exactly.
//!
//! Drift is caught under `--features sanity-check` by
//! [`TombstonedArrays::sanity_check_tombstone_invariants`] and
//! [`WakeableArrays::sanity_check_wake_invariants`]. Every container's
//! `sanity_check()` method should call both.

use crate::utils::{CacheTracking, PackedBitmap};
use factory_types::{DenseId, TICK_NEVER, Ticks};
use std::collections::BTreeSet;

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
// TombstonedArrays Trait
// =============================================================================

/// Trait for SoA arrays that support tombstone-based removal.
///
/// Tombstoning allows O(1) removal while preserving indices for other live entries.
/// Removed slots are marked dead and added to a free list for reuse.
///
/// Every container tracks a parallel `Vec<Self::Generation>` of generation
/// counters alongside the alive bitmap (`Self::Generation` is `u16` by default;
/// a `#[repr(transparent)]` newtype for the columns whose stamp escapes onto a
/// carrier/wire — #135). The generation sidecar is consulted **only** at wire
/// ingress via the `Universe::validate_*_ref` functions — internal `is_valid`
/// calls are pure liveness bitmap checks.
///
/// # Required Methods
///
/// Implementors must provide accessors to the underlying storage:
/// - `is_alive()` / `is_alive_mut()`: Bitmap tracking live slots
/// - `generations()` / `generations_mut()`: Generation counter sidecar
/// - `dead_count()` / `set_dead_count()`: Count of tombstoned slots
/// - `free_list()` / `free_list_mut()`: Min-first set of freed slot indices
/// - `id_to_width()`: Convert an id to the free-list element width
/// - `truncate_columns()`: Truncate every parallel SoA column to `new_len`
///
/// # Default Implementations
///
/// - `is_valid()`: Pure liveness check (bounds + alive bit).
/// - `mark_removed()`: Standard tombstone bookkeeping.
/// - `alive_count()`: Count of live slots.
/// - `compact_tail()`: Drops trailing tombstones from every column.
/// - `sanity_check_tombstone_invariants()`: Debug-only invariant audit.
pub trait TombstonedArrays {
    /// The ID type for this array (e.g., `FactoryId`, `BeltId`).
    type Id: DenseId;

    /// The integer width used for the free-list and slot index storage.
    ///
    /// Segment-local containers use `u16`; universe-level containers use `u32`.
    /// `Ord` is required because the free list is a min-first `BTreeSet`.
    type Width: Copy + Ord + std::fmt::Display + WidthToUsize;

    /// The element type of the generation sidecar (#135).
    ///
    /// Defaults to `u16` via `impl_tombstoned_arrays!` for every container
    /// whose generation never escapes onto a carrier/wire. Containers whose
    /// stamp *travels* (today only `SegmentStationArrays` → `StationGeneration`)
    /// opt into a `#[repr(transparent)]` newtype over `u16` so the value is
    /// born typed in the storage column — 0 runtime cost, byte-identical
    /// archive. `Copy` backs the `generation()` accessor's `.copied()`; that is
    /// the only bound the trait's own defaults need (concrete callers that
    /// compare carry their own `Eq`). No `Into<u16>` bound here — the wire
    /// bridge in `check_tombstoned_generation` adds it per-call, leaving #76's
    /// future "widen a sidecar to `u32`" escape hatch open.
    type Generation: Copy + Eq;

    /// Returns the is_alive bitmap.
    fn is_alive(&self) -> &PackedBitmap;

    /// Returns mutable access to the is_alive bitmap.
    fn is_alive_mut(&mut self) -> &mut PackedBitmap;

    /// Returns the generation counters.
    fn generations(&self) -> &[Self::Generation];

    /// Returns mutable access to the generation counters.
    fn generations_mut(&mut self) -> &mut Vec<Self::Generation>;

    /// Returns the dead count.
    fn dead_count(&self) -> usize;

    /// Sets the dead count.
    fn set_dead_count(&mut self, count: usize);

    /// Returns the min-first free-slot set.
    fn free_list(&self) -> &BTreeSet<Self::Width>;

    /// Returns mutable access to the min-first free-slot set.
    fn free_list_mut(&mut self) -> &mut BTreeSet<Self::Width>;

    /// Converts an id into the width used by `free_list`.
    ///
    /// Emitted per-impl by `impl_tombstoned_arrays!` because the legal cast
    /// differs between segment-local (`u16` width) and universe-level (`u32`
    /// width) shapes.
    fn id_to_width(id: Self::Id) -> Self::Width;

    /// Truncates every parallel SoA column owned by this container to
    /// `new_len`, dropping the tail. Called by [`Self::compact_tail`] after it
    /// has determined how many trailing slots are dead. Implementors must NOT
    /// touch `is_alive`, `generations`, `free_list`, or `dead_count` — the
    /// default `compact_tail` handles those.
    ///
    /// Wakeable containers should truncate `wake_at_tick` here alongside
    /// their other columns.
    fn truncate_columns(&mut self, new_len: usize);

    // === Default Implementations ===

    /// Returns whether an ID is valid (in bounds and alive).
    ///
    /// Pure liveness check — the generation sidecar is consulted only at wire
    /// ingress via `Universe::validate_*_ref`, never here.
    #[inline]
    fn is_valid(&self, id: Self::Id) -> bool {
        let idx = id.to_index();
        idx < self.generations().len() && self.is_alive().get(idx)
    }

    /// Returns the stored generation counter for a slot, or `None` if `idx`
    /// is out of range. Wire-ingress validates use
    /// `world::ref_validation::check_tombstoned_generation`, which calls
    /// this; tests and the few public `*_generation()` accessors on `Universe`
    /// also call it directly.
    #[inline]
    fn generation(&self, idx: usize) -> Option<Self::Generation> {
        self.generations().get(idx).copied()
    }

    /// Marks a slot as removed (tombstoned).
    ///
    /// This performs the common tombstone bookkeeping:
    /// - Clears the alive bit
    /// - Increments the dead count
    /// - Adds the index to the free list
    ///
    /// **Important:** Callers should perform any custom cleanup (e.g., clearing
    /// connection lists, collecting buffer IDs, resetting `wake_at_tick`)
    /// *before* calling this method.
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
        self.free_list_mut().insert(Self::id_to_width(id));
        true
    }

    /// Returns the number of alive entries.
    #[inline]
    fn alive_count(&self) -> usize {
        self.generations().len().saturating_sub(self.dead_count())
    }

    /// Drops trailing tombstones from every parallel column.
    ///
    /// Scans `is_alive` from the back to find the longest run of dead slots,
    /// then:
    /// 1. Calls [`truncate_columns`](Self::truncate_columns) so the container
    ///    can drop the tail of each parallel SoA Vec (including
    ///    `wake_at_tick` for wakeable containers).
    /// 2. Truncates `generations` and shrinks it.
    /// 3. Resizes the `is_alive` bitmap.
    /// 4. Updates `dead_count`.
    /// 5. Drops now-out-of-range entries from the free list.
    ///
    /// Does not renumber live slots, so it is always safe to call without
    /// touching `order_dirty` — cached ids pointing at live slots remain
    /// valid. Caller-driven: decide per workload when to invoke it (tick
    /// boundary, save time, level teardown, etc.).
    fn compact_tail(&mut self) {
        let old_len = self.generations().len();
        let mut new_len = old_len;
        while new_len > 0 && !self.is_alive().get(new_len - 1) {
            new_len -= 1;
        }
        if new_len == old_len {
            return;
        }

        let removed = old_len - new_len;
        self.truncate_columns(new_len);

        let generations = self.generations_mut();
        generations.truncate(new_len);
        generations.shrink_to_fit();

        self.is_alive_mut().resize(new_len);
        self.set_dead_count(self.dead_count() - removed);

        self.free_list_mut().retain(|w| w.to_usize() < new_len);
    }

    /// Asserts that every parallel SoA column owned by this container has the
    /// same length as `expected`. Overridden by `impl_tombstoned_arrays!` from
    /// the `columns = [...]` list so column drift in a hand-rolled `add` is
    /// caught centrally. Defaults to a no-op so non-macro implementors
    /// (e.g. test mocks) need no additional wiring.
    #[cfg(feature = "sanity-check")]
    fn check_column_lens_against(&self, _expected: usize) {}

    /// Checks tombstone invariants shared by all SoA types.
    ///
    /// Verifies:
    /// 1. Generation array length matches `array_len`
    /// 2. Bitmap capacity is sufficient
    /// 3. Every parallel data column length matches `array_len` (via
    ///    [`check_column_lens_against`](Self::check_column_lens_against),
    ///    which the macro fills in from the `columns = [...]` list)
    /// 4. Free list indices are in bounds and point to dead slots
    /// 5. Alive count (bitmap set bits) matches `array_len - dead_count`
    ///
    /// Callers should still check per-alive invariants separately.
    #[cfg(feature = "sanity-check")]
    fn sanity_check_tombstone_invariants(&self, array_len: usize) {
        debug_assert_eq!(self.generations().len(), array_len);
        debug_assert!(self.is_alive().len() >= array_len);

        self.check_column_lens_against(array_len);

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
/// - `drain_due_into()`: Collect all IDs due to wake at the current tick
pub trait WakeableArrays: TombstonedArrays {
    /// Entity-kind tag for the write-only wake-trace recorder (determinism
    /// parity harness). Only the generic [`Self::wake`] body below reads it;
    /// arenas with a custom inherent `wake` still declare it to satisfy the
    /// trait. Costs nothing at runtime — it is a compile-time constant.
    const WAKE_TRACE_KIND: crate::utils::wake_trace::WakeKind;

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

    /// Marks `id` dirty in the entity-type-appropriate slot of
    /// `tracking`. Each impl picks the right `CacheTracking` field
    /// (e.g. `FactoryArrays` → `factory_dirty`, `RouterArrays` →
    /// `router_dirty`).
    ///
    /// Used by [`Self::wake`]'s default impl to fold the cache mark into
    /// the wake operation when the schedule actually advances. Adding a
    /// new wakeable arena requires only one impl of this method — the
    /// shared `wake` body stays unchanged.
    fn mark_dirty_in_tracking(tracking: &mut CacheTracking, arena_len: usize, id: Self::Id);

    /// Schedules a wake at the given tick.
    /// If already scheduled for an earlier tick, keeps the earlier wake.
    ///
    /// `tracking` (if `Some`) gets a dirty bit set for the entity's slot
    /// when the wake actually advances the schedule. Every wake implies
    /// the entity's observable state changed, so client cache layers
    /// should resync. Pass `None` for server-only builds, test code, or
    /// internal idempotent re-wakes that genuinely have no observable
    /// effect.
    #[inline]
    fn wake(&mut self, id: Self::Id, tick: Ticks, tracking: Option<&mut CacheTracking>) {
        let idx = id.to_index();
        let slice = self.wake_at_tick_slice_mut();
        let slice_len = slice.len();
        if let Some(slot) = slice.get_mut(idx)
            && *slot > tick
        {
            *slot = tick;
            if let Some(t) = tracking {
                Self::mark_dirty_in_tracking(t, slice_len, id);
            }
            // Write-only wake-trace (no-op without `wake-trace`); records the
            // meaningful wake — the one that actually advanced the schedule.
            crate::utils::wake_trace::record(Self::WAKE_TRACE_KIND, idx as u32, tick);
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
    /// Implementors return `(&PackedBitmap, &mut [Ticks])` giving read access
    /// to the alive bitmap plus write access to `wake_at_tick` for clearing
    /// one-shot wakes.
    fn drain_due_parts(&mut self) -> (&PackedBitmap, &mut [Ticks]);

    /// Drains entities that are due to run at the current tick into a bitmap.
    ///
    /// Sets bits in `target` for IDs where `wake_at_tick <= current_tick`.
    /// Clears the wake (one-shot) for drained IDs.
    ///
    /// Uses bitmap-accelerated scan to skip dead slots efficiently.
    /// Zero allocation: bits are set directly on a pre-allocated bitmap.
    fn drain_due_into(&mut self, current_tick: Ticks, target: &mut PackedBitmap) {
        let (alive, wake_ticks) = self.drain_due_parts();
        for idx in alive.iter_set_bits() {
            if wake_ticks[idx] <= current_tick {
                wake_ticks[idx] = TICK_NEVER;
                target.set(idx);
            }
        }
    }

    /// Checks wakeable invariants — `wake_at_tick.len() == array_len`.
    ///
    /// Called from each wakeable container's `sanity_check()` alongside
    /// `sanity_check_tombstone_invariants`.
    #[cfg(feature = "sanity-check")]
    fn sanity_check_wake_invariants(&self, array_len: usize) {
        debug_assert_eq!(
            self.wake_at_tick_slice().len(),
            array_len,
            "wake_at_tick length drift (expected {})",
            array_len
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::DenseId;

    /// Minimal `TombstonedArrays` implementor used to validate the default
    /// `compact_tail` / `mark_removed` orchestration independently of any
    /// real SoA container.
    #[derive(Default)]
    struct MockArrays {
        values: Vec<u32>,
        is_alive: PackedBitmap,
        generations: Vec<u16>,
        free_list: BTreeSet<u16>,
        dead_count: usize,
    }

    #[derive(Copy, Clone, Debug, Eq, PartialEq)]
    struct MockId(u16);
    impl DenseId for MockId {
        fn to_index(self) -> usize {
            self.0 as usize
        }
        fn from_index(idx: usize) -> Self {
            MockId(idx as u16)
        }
    }

    impl TombstonedArrays for MockArrays {
        type Id = MockId;
        type Width = u16;
        type Generation = u16;
        fn is_alive(&self) -> &PackedBitmap {
            &self.is_alive
        }
        fn is_alive_mut(&mut self) -> &mut PackedBitmap {
            &mut self.is_alive
        }
        fn generations(&self) -> &[u16] {
            &self.generations
        }
        fn generations_mut(&mut self) -> &mut Vec<u16> {
            &mut self.generations
        }
        fn dead_count(&self) -> usize {
            self.dead_count
        }
        fn set_dead_count(&mut self, count: usize) {
            self.dead_count = count;
        }
        fn free_list(&self) -> &BTreeSet<u16> {
            &self.free_list
        }
        fn free_list_mut(&mut self) -> &mut BTreeSet<u16> {
            &mut self.free_list
        }
        fn id_to_width(id: MockId) -> u16 {
            id.0
        }
        fn truncate_columns(&mut self, new_len: usize) {
            self.values.truncate(new_len);
            self.values.shrink_to_fit();
        }
    }

    impl MockArrays {
        fn add(&mut self, v: u32) -> MockId {
            if let Some(idx) = self.free_list.pop_first() {
                let i = idx as usize;
                self.generations[i] = self.generations[i].wrapping_add(1);
                self.is_alive.set(i);
                self.values[i] = v;
                self.dead_count -= 1;
                MockId(idx)
            } else {
                let idx = self.values.len();
                self.is_alive.resize(idx + 1);
                self.is_alive.set(idx);
                self.generations.push(0);
                self.values.push(v);
                MockId(idx as u16)
            }
        }
    }

    #[test]
    fn compact_tail_drops_trailing_dead_slots() {
        let mut m = MockArrays::default();
        for i in 0..10 {
            m.add(i);
        }
        for i in 5..10 {
            assert!(m.mark_removed(MockId(i)));
        }
        m.compact_tail();
        assert_eq!(m.generations().len(), 5);
        assert_eq!(m.alive_count(), 5);
        assert_eq!(m.dead_count(), 0);
        assert!(m.free_list().is_empty());
        // is_alive bitmap shrunk in lockstep
        assert_eq!(m.is_alive().len(), 5);
        // Next allocate extends past the old tail
        let id = m.add(99);
        assert_eq!(id, MockId(5));
    }

    #[test]
    fn compact_tail_preserves_interior_holes() {
        let mut m = MockArrays::default();
        for i in 0..10 {
            m.add(i);
        }
        m.mark_removed(MockId(2));
        m.mark_removed(MockId(4));
        m.compact_tail();
        assert_eq!(m.generations().len(), 10);
        assert_eq!(m.dead_count(), 2);
        assert_eq!(m.free_list().len(), 2);
    }

    #[test]
    fn min_first_reuse_returns_lowest_freed_slot() {
        let mut m = MockArrays::default();
        for i in 0..5 {
            m.add(i);
        }
        // Free 4, 3, 1 out of insertion order; min-first returns 1.
        m.mark_removed(MockId(4));
        m.mark_removed(MockId(3));
        m.mark_removed(MockId(1));
        assert_eq!(m.add(99), MockId(1));
        assert_eq!(m.add(99), MockId(3));
        assert_eq!(m.add(99), MockId(4));
    }

    #[test]
    fn compact_tail_mixed_interior_and_trailing() {
        let mut m = MockArrays::default();
        for i in 0..10 {
            m.add(i);
        }
        // Free interior 3 and trailing 7-9.
        m.mark_removed(MockId(3));
        for i in 7..10 {
            m.mark_removed(MockId(i));
        }
        m.compact_tail();
        // Tail shrinks to 7, interior hole at 3 stays.
        assert_eq!(m.generations().len(), 7);
        assert_eq!(m.dead_count(), 1);
        assert_eq!(m.free_list().len(), 1);
        assert!(m.free_list().contains(&3));
    }

    #[test]
    fn compact_tail_full_reclaim() {
        let mut m = MockArrays::default();
        for i in 0..8 {
            m.add(i);
        }
        for i in 0..8 {
            m.mark_removed(MockId(i));
        }
        m.compact_tail();
        assert_eq!(m.generations().len(), 0);
        assert_eq!(m.dead_count(), 0);
        assert!(m.free_list().is_empty());
    }
}
