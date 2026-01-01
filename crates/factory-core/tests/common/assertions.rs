//! Assertion helpers for integration tests.
//!
//! Common assertions used across test files.

use factory_core::logistics::Storage;
use factory_types::ItemType;

/// Counts items of a specific type in storage.
pub fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

/// Asserts that items were distributed across storages within a tolerance.
///
/// Useful for testing round-robin distribution in routers.
pub fn assert_items_distributed(
    storages: &[&Storage],
    item_type: ItemType,
    expected_per_storage: u32,
    tolerance: u32,
) {
    for (i, storage) in storages.iter().enumerate() {
        let actual = storage.item_count(item_type);
        let min = expected_per_storage.saturating_sub(tolerance);
        let max = expected_per_storage + tolerance;
        assert!(
            (min..=max).contains(&actual),
            "Storage {} has {} items, expected {} +/- {}",
            i,
            actual,
            expected_per_storage,
            tolerance
        );
    }
}
