//! Shared primitive types used across the factory library.

// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/// Energy measured in Joules (J).
pub type Energy = u64;

/// Power measured in Watts (W) = Joules per tick in simulation terms.
pub type Power = u64;

/// Number of simulation ticks.
pub type Ticks = u64;

/// A factory component that can be advanced by a single tick.
///
/// This trait is implemented by components that perform work over time,
/// such as belts (moving items), factories (producing items), and routers
/// (distributing items). Each tick represents a discrete time step in the
/// simulation.
pub trait Runnable {
    /// Advances the component by a single tick.
    ///
    /// The component should process as much work as possible within a
    /// single tick. Components may stall if they lack inputs, outputs,
    /// or other resources needed to continue.
    fn run(&mut self);
}

/*
 * The size of a single item in world units.
 * This value should remain a power of two for performance reasons.
 */
pub const ITEM_SIZE: u32 = 128;

/**
 * A batch of items of a specific type and quantity. Not tied to a belt or storage unit.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ItemBatch {
    pub item_type: ItemType,
    pub quantity: u32,
}
