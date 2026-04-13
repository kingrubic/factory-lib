//! Macros for reducing SoA tombstone and generational ID boilerplate.
//!
//! - `impl_generational_id!`: Generates `GenerationalId` trait impl for an ID type.
//! - `impl_tombstoned_arrays!`: Generates `TombstonedArrays` trait impl for a SoA type.

/// Generates a `GenerationalId` trait implementation for an ID type.
///
/// The target type must have pub fields `index: $width` and `generation: $width`.
///
/// # Example
///
/// ```ignore
/// impl_generational_id!(factory_types::FactoryId, u16);
/// impl_generational_id!(factory_types::EnergyBufferId, u32);
/// ```
macro_rules! impl_generational_id {
    ($Type:ty, $width:ty) => {
        impl $crate::utils::soa_lifecycle::GenerationalId for $Type {
            type Width = $width;

            #[inline]
            fn idx(&self) -> usize {
                self.index as usize
            }

            #[inline]
            fn generation(&self) -> $width {
                self.generation
            }

            #[inline]
            fn raw_index(&self) -> $width {
                self.index
            }

            #[inline]
            fn from_parts(index: $width, generation: $width) -> Self {
                Self { index, generation }
            }
        }
    };
}

pub(crate) use impl_generational_id;

/// Generates a `TombstonedArrays` trait implementation for a SoA type.
///
/// The target type must have these fields:
/// - `is_alive: PackedBitmap`
/// - `generations: Vec<Width>`  (where Width matches the ID's `GenerationalId::Width`)
/// - `dead_count: usize`
/// - `free_list: Vec<Width>`
///
/// # Example
///
/// ```ignore
/// impl_tombstoned_arrays!(BeltSleepArrays, BeltId);
/// impl_tombstoned_arrays!(EnergyBufferArrays, EnergyBufferId);
/// ```
macro_rules! impl_tombstoned_arrays {
    // Legacy arm: generational id. Width comes from the `GenerationalId` impl,
    // `compare_generation` compares against the id's generation counter, and
    // `id_to_width` returns `id.raw_index()`.
    ($Type:ty, $IdType:ty) => {
        impl $crate::utils::soa_lifecycle::TombstonedArrays for $Type {
            type Id = $IdType;
            type Width = <$IdType as $crate::utils::soa_lifecycle::GenerationalId>::Width;

            #[inline]
            fn is_alive(&self) -> &$crate::utils::PackedBitmap {
                &self.is_alive
            }

            #[inline]
            fn is_alive_mut(&mut self) -> &mut $crate::utils::PackedBitmap {
                &mut self.is_alive
            }

            #[inline]
            fn generations(&self) -> &[Self::Width] {
                &self.generations
            }

            #[inline]
            fn generations_mut(&mut self) -> &mut Vec<Self::Width> {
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
            fn free_list(&self) -> &[Self::Width] {
                &self.free_list
            }

            #[inline]
            fn free_list_mut(&mut self) -> &mut Vec<Self::Width> {
                &mut self.free_list
            }

            #[inline]
            fn compare_generation(id: Self::Id, stored: Self::Width) -> bool {
                <$IdType as $crate::utils::soa_lifecycle::GenerationalId>::generation(&id) == stored
            }

            #[inline]
            fn id_to_width(id: Self::Id) -> Self::Width {
                <$IdType as $crate::utils::soa_lifecycle::GenerationalId>::raw_index(&id)
            }
        }
    };

    // Narrow arm: `DenseId`-only id with `u16` storage. No generation check —
    // `compare_generation` uses the trait default (always true). The target
    // type must have `generations: Vec<u16>` and `free_list: Vec<u16>`.
    ($Type:ty, $IdType:ty, narrow) => {
        impl $crate::utils::soa_lifecycle::TombstonedArrays for $Type {
            type Id = $IdType;
            type Width = u16;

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
            fn free_list(&self) -> &[u16] {
                &self.free_list
            }

            #[inline]
            fn free_list_mut(&mut self) -> &mut Vec<u16> {
                &mut self.free_list
            }

            #[inline]
            fn id_to_width(id: Self::Id) -> u16 {
                <$IdType as factory_types::DenseId>::to_index(id) as u16
            }
        }

        impl $Type {
            /// Returns the stored generation counter for a slot, if the index
            /// is in bounds. Narrow-id containers track generations for future
            /// ABA support even though `is_valid` doesn't consult them today.
            #[inline]
            pub fn generation(&self, idx: usize) -> Option<u16> {
                self.generations.get(idx).copied()
            }
        }
    };
}

pub(crate) use impl_tombstoned_arrays;

// The narrow arm of `impl_tombstoned_arrays!` is exercised end-to-end by
// `StorageArrays` in `crate::logistics::storage_arrays` and its inline tests.
