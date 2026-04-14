//! Macros for reducing SoA tombstone boilerplate.
//!
//! - `impl_tombstoned_arrays!`: Generates a `TombstonedArrays` trait impl plus
//!   an inherent `generation(idx) -> Option<u16>` accessor for wire validation.

/// Generates a `TombstonedArrays` trait implementation for a SoA type.
///
/// The target type must have these fields:
/// - `is_alive: PackedBitmap`
/// - `generations: Vec<u16>` (the drift-threshold precondition from #76 locks
///   the sidecar width at `u16` for every container)
/// - `dead_count: usize`
/// - `free_list: Vec<$Width>`
///
/// `$Width` is typically `u16` for segment-local ids and `u32` for world-level
/// ids (per the world-global convention).
///
/// # Example
///
/// ```ignore
/// impl_tombstoned_arrays!(BeltSleepArrays, BeltId, narrow, u16);
/// impl_tombstoned_arrays!(EnergyBufferArrays, EnergyBufferId, narrow, u32);
/// ```
macro_rules! impl_tombstoned_arrays {
    ($Type:ty, $IdType:ty, narrow, $Width:ty) => {
        impl $crate::utils::soa_lifecycle::TombstonedArrays for $Type {
            type Id = $IdType;
            type Width = $Width;

            #[inline]
            fn is_alive(&self) -> &$crate::utils::PackedBitmap {
                &self.is_alive
            }

            #[inline]
            fn is_alive_mut(&mut self) -> &mut $crate::utils::PackedBitmap {
                &mut self.is_alive
            }

            #[inline]
            fn generations(&self) -> &[u16] {
                &self.generations
            }

            #[inline]
            fn generations_mut(&mut self) -> &mut Vec<u16> {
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
            fn free_list(&self) -> &[$Width] {
                &self.free_list
            }

            #[inline]
            fn free_list_mut(&mut self) -> &mut Vec<$Width> {
                &mut self.free_list
            }

            #[inline]
            fn id_to_width(id: Self::Id) -> $Width {
                <$IdType as factory_types::DenseId>::to_index(id) as $Width
            }
        }

        impl $Type {
            /// Returns the stored generation counter for a slot, if the index
            /// is in bounds. Consulted only at wire ingress via
            /// `World::validate_*_ref`; internal `is_valid` is a pure liveness
            /// bitmap check.
            #[inline]
            pub fn generation(&self, idx: usize) -> Option<u16> {
                self.generations.get(idx).copied()
            }
        }
    };
}

pub(crate) use impl_tombstoned_arrays;
