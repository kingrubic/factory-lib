//! Shared primitive types used across the factory library.

// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/*
 * The width of a single item in world units.
 */
pub const ITEM_WIDTH: u32 = 128;

/**
 * A batch of items of a specific type and quantity. Not tied to a belt or storage unit.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ItemBatch {
    pub item_type: ItemType,
    pub quantity: u32,
}
