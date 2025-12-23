//! Shared primitive types used across the factory library.

// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/// Energy measured in Joules (J).
pub type Energy = u64;

/// Power measured in Watts (W) = Joules per tick in simulation terms.
pub type Power = u64;

/// Number of simulation ticks.
pub type Ticks = u16;

/// A factory component that can be advanced by ticks.
///
/// This trait is implemented by components that perform work over time,
/// such as belts (moving items), factories (producing items), and splitters
/// (distributing items). Each tick represents a discrete time step in the
/// simulation.
pub trait Runnable {
    /// Advances the component by the given number of ticks.
    ///
    /// The component should process as much work as possible within the
    /// given tick budget. Components may stall early if they lack inputs,
    /// outputs, or other resources needed to continue.
    fn run(&mut self, ticks: Ticks);
}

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
