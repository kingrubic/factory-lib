//! Belt creation helpers for integration tests.
//!
//! Provides standardized belt configurations to avoid conflicting definitions.

use factory_core::logistics::Belt;
use factory_types::ITEM_SIZE;

/// Standard belt for basic tests (ITEM_SIZE length and speed).
///
/// This is the canonical "short" belt - items traverse in one tick.
pub fn standard_belt() -> Belt {
    Belt::new(ITEM_SIZE, ITEM_SIZE)
}

/// Long belt for router and multi-hop tests (10x ITEM_SIZE length).
///
/// Items take 10 ticks to traverse at standard speed.
pub fn long_belt() -> Belt {
    Belt::new(ITEM_SIZE * 10, ITEM_SIZE)
}

/// Fast belt for throughput tests (1000 length, 128 speed).
///
/// High-speed belt for stress testing item flow.
pub fn fast_belt() -> Belt {
    Belt::new(1000, 128)
}
