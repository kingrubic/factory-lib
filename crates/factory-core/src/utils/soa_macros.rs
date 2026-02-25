//! Macros for reducing SoA tombstone boilerplate.
//!
//! The `impl_tombstoned_arrays!` macro generates the `TombstonedArrays` trait
//! implementation for SoA types that use the standard tombstone fields:
//! `is_alive`, `generations`, `dead_count`, and `free_list`.

/// Generates a `TombstonedArrays` trait implementation for a SoA type.
///
/// The target type must have these fields:
/// - `is_alive: PackedBitmap`
/// - `generations: Vec<u32>`
/// - `dead_count: usize`
/// - `free_list: Vec<u32>`
///
/// # Example
///
/// ```ignore
/// impl_tombstoned_arrays!(BeltSleepArrays, BeltId);
/// ```
macro_rules! impl_tombstoned_arrays {
    ($Type:ty, $IdType:ty) => {
        impl $crate::utils::soa_lifecycle::TombstonedArrays for $Type {
            type Id = $IdType;

            #[inline]
            fn is_alive(&self) -> &$crate::utils::PackedBitmap {
                &self.is_alive
            }

            #[inline]
            fn is_alive_mut(&mut self) -> &mut $crate::utils::PackedBitmap {
                &mut self.is_alive
            }

            #[inline]
            fn generations(&self) -> &[u32] {
                &self.generations
            }

            #[inline]
            fn generations_mut(&mut self) -> &mut Vec<u32> {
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
            fn free_list_mut(&mut self) -> &mut Vec<u32> {
                &mut self.free_list
            }
        }
    };
}

pub(crate) use impl_tombstoned_arrays;
