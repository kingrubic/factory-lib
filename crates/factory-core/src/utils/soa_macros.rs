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

// =============================================================================
// Narrow-id macro test
// =============================================================================
//
// TODO(#77): delete this when #77 lands real `StorageArrays` via the narrow
// arm. The test exists so #89 ships with end-to-end coverage of the narrow
// emission path without waiting on #77.
#[cfg(test)]
mod narrow_id_tests {
    use crate::utils::PackedBitmap;
    use crate::utils::soa_lifecycle::TombstonedArrays;
    use factory_types::DenseId;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct TestNarrowId(u16);

    impl DenseId for TestNarrowId {
        #[inline]
        fn to_index(self) -> usize {
            self.0 as usize
        }

        #[inline]
        fn from_index(idx: usize) -> Self {
            Self(idx as u16)
        }
    }

    #[derive(Default)]
    struct TestArrays {
        is_alive: PackedBitmap,
        generations: Vec<u16>,
        free_list: Vec<u16>,
        dead_count: usize,
        data: Vec<u32>,
    }

    impl TestArrays {
        fn allocate(&mut self, value: u32) -> TestNarrowId {
            if let Some(idx_u16) = self.free_list.pop() {
                let idx = idx_u16 as usize;
                self.data[idx] = value;
                self.is_alive.set(idx);
                self.dead_count -= 1;
                TestNarrowId(idx_u16)
            } else {
                let idx = self.data.len();
                self.data.push(value);
                self.generations.push(0);
                self.is_alive.resize(idx + 1);
                self.is_alive.set(idx);
                TestNarrowId(idx as u16)
            }
        }
    }

    crate::utils::soa_macros::impl_tombstoned_arrays!(TestArrays, TestNarrowId, narrow);

    #[test]
    fn narrow_arm_lifecycle() {
        let mut arr = TestArrays::default();

        let a = arr.allocate(10);
        let b = arr.allocate(20);
        let c = arr.allocate(30);

        assert!(arr.is_valid(a));
        assert!(arr.is_valid(b));
        assert!(arr.is_valid(c));
        assert_eq!(arr.alive_count(), 3);

        assert!(arr.mark_removed(b));
        assert!(!arr.is_valid(b));
        assert_eq!(arr.alive_count(), 2);
        assert_eq!(arr.dead_count(), 1);
        assert_eq!(arr.free_list(), &[1]);

        // Re-allocate into the freed slot.
        let d = arr.allocate(40);
        assert_eq!(d.to_index(), 1);
        assert!(arr.is_valid(d));
        assert_eq!(arr.alive_count(), 3);
        assert_eq!(arr.dead_count(), 0);

        // Narrow ids have no generation check: pure liveness.
        assert!(arr.is_valid(TestNarrowId(0)));
        assert!(!arr.is_valid(TestNarrowId(99)));

        // `generation()` read accessor is emitted unconditionally on narrow arm.
        assert_eq!(arr.generation(0), Some(0));
        assert_eq!(arr.generation(99), None);
    }
}
