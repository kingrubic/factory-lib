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
            fn generations(
                &self,
            ) -> &[<$IdType as $crate::utils::soa_lifecycle::GenerationalId>::Width] {
                &self.generations
            }

            #[inline]
            fn generations_mut(
                &mut self,
            ) -> &mut Vec<<$IdType as $crate::utils::soa_lifecycle::GenerationalId>::Width> {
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
            fn free_list(
                &self,
            ) -> &[<$IdType as $crate::utils::soa_lifecycle::GenerationalId>::Width] {
                &self.free_list
            }

            #[inline]
            fn free_list_mut(
                &mut self,
            ) -> &mut Vec<<$IdType as $crate::utils::soa_lifecycle::GenerationalId>::Width> {
                &mut self.free_list
            }
        }
    };
}

pub(crate) use impl_tombstoned_arrays;
