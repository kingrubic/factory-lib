//! Per-segment client-cache dirty / removed tracking bitmaps.
//!
//! Groups every per-tick cache-tracking signal that the simulation
//! exposes to `factory-client`. Replaces the earlier shape where a
//! dozen `sync_*` `PackedBitmap` fields lived directly on `Segment` and
//! arena `wake` / `remove` methods threaded each one through their
//! signature individually.
//!
//! The signals carried here are:
//!
//! | Bitmap | Producer | Consumer |
//! |---|---|---|
//! | `factory_dirty` / `belt_dirty` / `router_dirty` / `storage_dirty` / `slot_bank_dirty` | mutation paths + arena `wake` | `apply_dirty_caches` walks them |
//! | `factory_removed` / `belt_removed` / `router_removed` / `storage_removed` / `slot_bank_removed` / `tank_removed` | arena `remove` | `apply_dirty_caches` unobserves them |
//! | `factory_buffer_ids_changed` | recipe-resize sites | `apply_dirty_caches` invalidates the buffer-ID cache layer |
//!
//! ## Why one struct
//!
//! - **One disjoint borrow per arena call.** Arena `wake` / `remove`
//!   methods take `Option<&mut CacheTracking>` and select the right
//!   field internally (via the `WakeableArrays::mark_dirty_in_tracking`
//!   trait method for shared `wake` defaults, or directly inside
//!   inherent methods). Adding a new signal is localized to this
//!   module — no callsite churn.
//! - **Borrow shape is identical to the per-bitmap version.** A
//!   `&mut CacheTracking` is a single disjoint subfield borrow off
//!   `&mut Segment`, exactly like the prior `&mut sync_dirty_factories`
//!   was. Multiple arenas can be touched in sequence by reborrowing
//!   the option (`Option::as_deref_mut`) or via auto-reborrow in
//!   method-call argument position.
//!
//! ## Server-only builds
//!
//! All mutator methods on `CacheTracking` (`mark_*`, `prepare`, `clear`)
//! have their bodies cfg-gated behind `feature = "client-cache-tracking"`.
//! When the feature is off, every `mark_*` call collapses to a no-op
//! and `prepare` / `clear` walk no fields. The 12 `PackedBitmap` fields
//! stay on the struct unconditionally (~288 bytes/segment), traded
//! against the alternative of cfg-gating ~130 callsites with
//! `#[cfg]` attrs. Compile-time validation: `factory-client` declares
//! the feature unconditionally on its `factory-core` dep, so any
//! binary depending on `factory-client` automatically pulls it in.

use crate::utils::PackedBitmap;
use factory_types::{BeltId, FactoryId, FluidTankId, RouterId, SlotBankId, StorageId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Per-segment dirty / removed tracking bitmaps for client cache sync.
///
/// See module docs for the full signal table. Lifecycle is owned by
/// `Segment::prepare_sync_bitmaps` (resize-without-clear at the start
/// of each tick) and `Segment::clear_dirty_bitmaps` (clear at the end
/// of `sync_entities`). Mutation paths set bits via the `mark_*`
/// helpers; arena `wake` / `remove` methods set bits via
/// [`crate::utils::WakeableArrays::mark_dirty_in_tracking`] (for shared
/// trait wakes) or directly (for inherent `wake` / `remove` on belt /
/// slot-bank / storage / fluid-tank / router / factory arenas).
///
/// On Segment the field is annotated `#[rkyv(with = rkyv::with::Skip)]`
/// so the bitmaps don't ride the wire — they're per-tick state and
/// get re-derived from execution dispatch / mutation on the receiving
/// side. The `Archive` derives here are vestigial (Skip uses `Default`
/// for deserialization) but kept for potential future use.
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CacheTracking {
    // Dirty bitmaps — mutation-time and event-driven cache-sync signal.
    pub(crate) factory_dirty: PackedBitmap,
    pub(crate) router_dirty: PackedBitmap,
    pub(crate) storage_dirty: PackedBitmap,
    pub(crate) slot_bank_dirty: PackedBitmap,
    pub(crate) belt_dirty: PackedBitmap,

    // Removed bitmaps — tombstoned-this-tick signal for cache pruning.
    pub(crate) factory_removed: PackedBitmap,
    pub(crate) router_removed: PackedBitmap,
    pub(crate) storage_removed: PackedBitmap,
    pub(crate) slot_bank_removed: PackedBitmap,
    pub(crate) belt_removed: PackedBitmap,
    pub(crate) tank_removed: PackedBitmap,

    // Buffer-ID-changed bitmap — recipe-resize-only signal so the
    // client cache invalidates buffer IDs without paying a per-dirty-
    // factory slice-compare on the hot push/pull path.
    pub(crate) factory_buffer_ids_changed: PackedBitmap,
}

/// Per-tick arena-length snapshot used by [`CacheTracking::prepare`]
/// to keep every bitmap aligned with its underlying entity arena.
///
/// Bitmaps are resized (not cleared) so mutation-time bits set between
/// ticks survive into `sync_entities`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ArenaLens {
    pub factories: usize,
    pub routers: usize,
    pub storages: usize,
    pub slot_banks: usize,
    pub belts: usize,
    pub tanks: usize,
}

impl CacheTracking {
    /// Per-tick prepare: resize every bitmap to match its arena length
    /// without clearing. Bits set by mutation between ticks must
    /// survive into `sync_entities`.
    ///
    /// Server-only builds (feature off) compile this to an empty body
    /// — the bitmaps stay at len 0 because no `mark_*` ever populated
    /// them.
    #[inline]
    pub fn prepare(&mut self, lens: ArenaLens) {
        #[cfg(feature = "client-cache-tracking")]
        {
            self.factory_dirty.resize(lens.factories);
            self.router_dirty.resize(lens.routers);
            self.storage_dirty.resize(lens.storages);
            self.slot_bank_dirty.resize(lens.slot_banks);
            self.belt_dirty.resize(lens.belts);
            self.factory_removed.resize(lens.factories);
            self.router_removed.resize(lens.routers);
            self.storage_removed.resize(lens.storages);
            self.slot_bank_removed.resize(lens.slot_banks);
            self.belt_removed.resize(lens.belts);
            self.tank_removed.resize(lens.tanks);
            self.factory_buffer_ids_changed.resize(lens.factories);
        }
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = lens;
    }

    /// Per-tick clear: zero every bitmap after `sync_entities` has read
    /// them.
    #[inline]
    pub fn clear(&mut self) {
        #[cfg(feature = "client-cache-tracking")]
        {
            self.factory_dirty.clear();
            self.router_dirty.clear();
            self.storage_dirty.clear();
            self.slot_bank_dirty.clear();
            self.belt_dirty.clear();
            self.factory_removed.clear();
            self.router_removed.clear();
            self.storage_removed.clear();
            self.slot_bank_removed.clear();
            self.belt_removed.clear();
            self.tank_removed.clear();
            self.factory_buffer_ids_changed.clear();
        }
    }

    // ===== Read accessors (used by factory-client) =====

    #[inline]
    pub fn factory_dirty(&self) -> &PackedBitmap {
        &self.factory_dirty
    }
    #[inline]
    pub fn router_dirty(&self) -> &PackedBitmap {
        &self.router_dirty
    }
    #[inline]
    pub fn storage_dirty(&self) -> &PackedBitmap {
        &self.storage_dirty
    }
    #[inline]
    pub fn slot_bank_dirty(&self) -> &PackedBitmap {
        &self.slot_bank_dirty
    }
    #[inline]
    pub fn belt_dirty(&self) -> &PackedBitmap {
        &self.belt_dirty
    }
    #[inline]
    pub fn factory_removed(&self) -> &PackedBitmap {
        &self.factory_removed
    }
    #[inline]
    pub fn router_removed(&self) -> &PackedBitmap {
        &self.router_removed
    }
    #[inline]
    pub fn storage_removed(&self) -> &PackedBitmap {
        &self.storage_removed
    }
    #[inline]
    pub fn slot_bank_removed(&self) -> &PackedBitmap {
        &self.slot_bank_removed
    }
    #[inline]
    pub fn belt_removed(&self) -> &PackedBitmap {
        &self.belt_removed
    }
    #[inline]
    pub fn tank_removed(&self) -> &PackedBitmap {
        &self.tank_removed
    }
    #[inline]
    pub fn factory_buffer_ids_changed(&self) -> &PackedBitmap {
        &self.factory_buffer_ids_changed
    }

    // ===== Mark mutators =====
    //
    // Every helper takes the current arena length so the underlying
    // `PackedBitmap::set_with_grow` can auto-resize. Server-only
    // builds compile each body to an empty no-op (the params are
    // consumed via `let _ = ...` to silence unused-variable lints).

    #[inline]
    pub fn mark_factory_dirty(&mut self, arena_len: usize, id: FactoryId) {
        #[cfg(feature = "client-cache-tracking")]
        self.factory_dirty.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_router_dirty(&mut self, arena_len: usize, id: RouterId) {
        #[cfg(feature = "client-cache-tracking")]
        self.router_dirty.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_storage_dirty(&mut self, arena_len: usize, id: StorageId) {
        #[cfg(feature = "client-cache-tracking")]
        self.storage_dirty.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_slot_bank_dirty(&mut self, arena_len: usize, id: SlotBankId) {
        #[cfg(feature = "client-cache-tracking")]
        self.slot_bank_dirty.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_belt_dirty(&mut self, arena_len: usize, id: BeltId) {
        #[cfg(feature = "client-cache-tracking")]
        self.belt_dirty.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_factory_removed(&mut self, arena_len: usize, id: FactoryId) {
        #[cfg(feature = "client-cache-tracking")]
        self.factory_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_router_removed(&mut self, arena_len: usize, id: RouterId) {
        #[cfg(feature = "client-cache-tracking")]
        self.router_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_storage_removed(&mut self, arena_len: usize, id: StorageId) {
        #[cfg(feature = "client-cache-tracking")]
        self.storage_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_slot_bank_removed(&mut self, arena_len: usize, id: SlotBankId) {
        #[cfg(feature = "client-cache-tracking")]
        self.slot_bank_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_belt_removed(&mut self, arena_len: usize, id: BeltId) {
        #[cfg(feature = "client-cache-tracking")]
        self.belt_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_tank_removed(&mut self, arena_len: usize, id: FluidTankId) {
        #[cfg(feature = "client-cache-tracking")]
        self.tank_removed.set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
    #[inline]
    pub fn mark_factory_buffer_ids_changed(&mut self, arena_len: usize, id: FactoryId) {
        #[cfg(feature = "client-cache-tracking")]
        self.factory_buffer_ids_changed
            .set_with_grow(arena_len, id.idx());
        #[cfg(not(feature = "client-cache-tracking"))]
        let _ = (arena_len, id);
    }
}
