//! Assertion helpers for integration tests.
//!
//! Common assertions used across test files.

use factory_core::logistics::Storage;
use factory_core::world::Segment;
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

/// Compares storage contents between two segments.
///
/// Asserts that total item counts match, and optionally compares specific item types.
pub fn compare_storage_contents(
    segment_a: &Segment,
    segment_b: &Segment,
    storage_idx: usize,
    item_types: &[ItemType],
) {
    let storage_a = &segment_a.storages()[storage_idx];
    let storage_b = &segment_b.storages()[storage_idx];

    let total_a = storage_a.total_item_count();
    let total_b = storage_b.total_item_count();

    assert_eq!(
        total_a, total_b,
        "Storage {} total item count differs: {} vs {}",
        storage_idx, total_a, total_b
    );

    for &item_type in item_types {
        let count_a = storage_a.item_count(item_type);
        let count_b = storage_b.item_count(item_type);
        assert_eq!(
            count_a, count_b,
            "Storage {} item count for type {} differs: {} vs {}",
            storage_idx, item_type, count_a, count_b
        );
    }
}

/// Compares belt item counts between two segments.
pub fn compare_belt_contents(segment_a: &Segment, segment_b: &Segment, belt_idx: usize) {
    let belt_a = &segment_a.belts()[belt_idx];
    let belt_b = &segment_b.belts()[belt_idx];

    let count_a = belt_a.item_count();
    let count_b = belt_b.item_count();

    assert_eq!(
        count_a, count_b,
        "Belt {} item count differs: {} vs {}",
        belt_idx, count_a, count_b
    );
}

/// Compares all segment state (tick, storages, belts) between two segments.
///
/// Use `item_types` to specify which item types to compare in storages.
pub fn compare_segment_state(segment_a: &Segment, segment_b: &Segment, item_types: &[ItemType]) {
    // Compare current tick
    assert_eq!(
        segment_a.current_tick(),
        segment_b.current_tick(),
        "Current tick differs"
    );

    // Compare all storages
    let storage_count = segment_a.storages().len();
    assert_eq!(
        storage_count,
        segment_b.storages().len(),
        "Storage count differs"
    );
    for idx in 0..storage_count {
        compare_storage_contents(segment_a, segment_b, idx, item_types);
    }

    // Compare all belts
    let belt_count = segment_a.belts().len();
    assert_eq!(belt_count, segment_b.belts().len(), "Belt count differs");
    for idx in 0..belt_count {
        compare_belt_contents(segment_a, segment_b, idx);
    }
}
