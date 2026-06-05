//! Macros for reducing SoA tombstone boilerplate.
//!
//! - `impl_tombstoned_arrays!`: Generates a `TombstonedArrays` trait impl; the
//!   trait's default `generation(idx) -> Option<Self::Generation>` accessor is
//!   what wire validation reads.

/// Generates a `TombstonedArrays` trait implementation for a SoA type.
///
/// The target type must have these fields:
/// - `is_alive: PackedBitmap`
/// - `generations: Vec<G>` where `G` is the optional `generation = G` argument
///   (default `u16`). #135 makes the element type parametric so a column whose
///   stamp escapes onto a carrier/wire can be a `#[repr(transparent)]` newtype
///   over `u16` (e.g. `StationGeneration`) — born typed at 0 runtime cost. The
///   #76 drift-threshold precondition still locks the on-wire generation
///   *width* at `u16` for every container.
/// - `dead_count: usize`
/// - `free_list: BTreeSet<$Width>` (min-first, so `compact_tail` can
///   reliably reclaim trailing tombstones)
///
/// `$Width` is typically `u16` for segment-local ids and `u32` for universe-level
/// ids (per the universe-global convention).
///
/// The `columns` list names every parallel data column the container owns,
/// including `wake_at_tick` for wakeable types. Each plain name is truncated
/// via `Vec::truncate` + `shrink_to_fit`; wrap a name in `flat()` to route
/// it through `FlatVecMap::truncate_entities`. Wrap a name in `custom()`
/// and implement a `truncate_<name>` method on the container if a column
/// needs bespoke truncation logic.
///
/// # Example
///
/// ```ignore
/// impl_tombstoned_arrays!(
///     BeltSleepArrays, BeltId, narrow, u16,
///     columns = [wake_at_tick, last_computed_tick]
/// );
/// impl_tombstoned_arrays!(
///     RouterArrays, RouterId, narrow, u16,
///     columns = [flat(port_lists), wake_at_tick]
/// );
/// // Opt a column into a typed generation newtype (#135):
/// impl_tombstoned_arrays!(
///     SegmentStationArrays, StationId, narrow, u16,
///     generation = StationGeneration, columns = [slot_states, configs]
/// );
/// ```
macro_rules! impl_tombstoned_arrays {
    // Explicit generation newtype (#135). This arm MUST precede the default
    // arm: the default arm's greedy `$($col:tt)*` would otherwise swallow
    // `generation = …, columns = […]` as column tokens and mis-parse.
    ($Type:ty, $IdType:ty, narrow, $Width:ty, generation = $Gen:ty, columns = [$($col:tt)*]) => {
        impl $crate::utils::soa_lifecycle::TombstonedArrays for $Type {
            type Id = $IdType;
            type Width = $Width;
            type Generation = $Gen;

            #[inline]
            fn is_alive(&self) -> &$crate::utils::PackedBitmap {
                &self.is_alive
            }

            #[inline]
            fn is_alive_mut(&mut self) -> &mut $crate::utils::PackedBitmap {
                &mut self.is_alive
            }

            #[inline]
            fn generations(&self) -> &[$Gen] {
                &self.generations
            }

            #[inline]
            fn generations_mut(&mut self) -> &mut Vec<$Gen> {
                &mut self.generations
            }

            #[inline]
            fn dead_count(&self) -> usize {
                self.dead_count
            }

            #[inline]
            fn set_dead_count(&mut self, count: usize) {
                self.dead_count = count;
            }

            #[inline]
            fn free_list(&self) -> &std::collections::BTreeSet<$Width> {
                &self.free_list
            }

            #[inline]
            fn free_list_mut(&mut self) -> &mut std::collections::BTreeSet<$Width> {
                &mut self.free_list
            }

            #[inline]
            fn id_to_width(id: Self::Id) -> $Width {
                <$IdType as factory_types::DenseId>::to_index(id) as $Width
            }

            #[inline]
            fn truncate_columns(&mut self, new_len: usize) {
                $crate::utils::soa_macros::truncate_column_list!(self, new_len, $($col)*);
            }

            #[cfg(feature = "sanity-check")]
            fn check_column_lens_against(&self, expected: usize) {
                $crate::utils::soa_macros::check_column_list!(self, expected, $($col)*);
            }
        }

    };

    // Default: `generation = u16` (every container whose stamp never escapes a
    // carrier/wire). Forwards to the explicit arm above.
    ($Type:ty, $IdType:ty, narrow, $Width:ty, columns = [$($col:tt)*]) => {
        $crate::utils::soa_macros::impl_tombstoned_arrays!(
            $Type, $IdType, narrow, $Width, generation = u16, columns = [$($col)*]
        );
    };
}

/// Helper macro: expands a comma-separated column list into a sequence of
/// truncation statements. Used by `impl_tombstoned_arrays!` to build the
/// `truncate_columns` body.
///
/// Each column entry is one of:
/// - `name` — plain field, truncated via `Vec::truncate(new_len)` +
///   `shrink_to_fit()`.
/// - `flat(name)` — `FlatVecMap` field, truncated via
///   `truncate_entities(new_len)`.
macro_rules! truncate_column_list {
    // Terminal: no more columns.
    ($self:ident, $new_len:ident $(,)?) => {};

    // flat(name)
    ($self:ident, $new_len:ident, flat($field:ident) $(, $($rest:tt)*)?) => {
        $self.$field.truncate_entities($new_len);
        $crate::utils::soa_macros::truncate_column_list!($self, $new_len $(, $($rest)*)?);
    };

    // bitmap(name) — PackedBitmap field, truncated via `resize`.
    ($self:ident, $new_len:ident, bitmap($field:ident) $(, $($rest:tt)*)?) => {
        $self.$field.resize($new_len);
        $crate::utils::soa_macros::truncate_column_list!($self, $new_len $(, $($rest)*)?);
    };

    // plain name
    ($self:ident, $new_len:ident, $field:ident $(, $($rest:tt)*)?) => {
        $self.$field.truncate($new_len);
        $self.$field.shrink_to_fit();
        $crate::utils::soa_macros::truncate_column_list!($self, $new_len $(, $($rest)*)?);
    };
}

/// Helper macro: expands a comma-separated column list into a sequence of
/// `debug_assert_eq!` statements that verify each column's length equals the
/// expected canonical length. Used by `impl_tombstoned_arrays!` to build the
/// `check_column_lens_against` body.
///
/// Handles the same column forms as `truncate_column_list!`:
/// - `name` — plain `Vec`-backed field, checked via `.len()`.
/// - `bitmap(name)` — `PackedBitmap` field, checked via `.len()`.
/// - `flat(name)` — `FlatVecMap` field, checked via `.entity_count()`.
#[cfg(feature = "sanity-check")]
macro_rules! check_column_list {
    // Terminal: no more columns.
    ($self:ident, $expected:ident $(,)?) => {};

    // flat(name) — FlatVecMap
    ($self:ident, $expected:ident, flat($field:ident) $(, $($rest:tt)*)?) => {
        debug_assert_eq!(
            $self.$field.entity_count(),
            $expected,
            concat!(stringify!($field), " (flat) length drift")
        );
        $crate::utils::soa_macros::check_column_list!($self, $expected $(, $($rest)*)?);
    };

    // bitmap(name) — PackedBitmap
    ($self:ident, $expected:ident, bitmap($field:ident) $(, $($rest:tt)*)?) => {
        debug_assert_eq!(
            $self.$field.len(),
            $expected,
            concat!(stringify!($field), " (bitmap) length drift")
        );
        $crate::utils::soa_macros::check_column_list!($self, $expected $(, $($rest)*)?);
    };

    // plain name — Vec-backed
    ($self:ident, $expected:ident, $field:ident $(, $($rest:tt)*)?) => {
        debug_assert_eq!(
            $self.$field.len(),
            $expected,
            concat!(stringify!($field), " length drift")
        );
        $crate::utils::soa_macros::check_column_list!($self, $expected $(, $($rest)*)?);
    };
}

#[cfg(feature = "sanity-check")]
pub(crate) use check_column_list;
pub(crate) use impl_tombstoned_arrays;
pub(crate) use truncate_column_list;
