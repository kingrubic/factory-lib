//! Lazy evaluation scheduling for factory components.
//!
//! This module provides execution step types for component scheduling.
//!
//! Components schedule wakes for future ticks via `wake_at_tick`. All wakes
//! are deferred to the next tick - there are no same-tick wakes. This ensures:
//! 1. The work set for each tick is known before execution starts
//! 2. Items propagate at a consistent speed regardless of topology
//! 3. No "teleportation" through belt→storage→belt chains

use crate::world::graph::GraphNode;
use factory_types::{BeltId, PortId};

/// A step in the linear execution order.
/// Components are sorted topologically (sources first, sinks last)
/// and executed in this order for cache-efficient traversal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExecutionStep {
    /// Advance items on a belt.
    Belt(BeltId),
    /// Execute a graph node (factory, storage, router, or station slot).
    Node(GraphNode),
}

impl ExecutionStep {
    /// Returns a unique ID for deterministic ordering within SCCs.
    /// IDs are ordered: Belts < Routers < Factories < Storages < StationSlots
    pub fn ordering_key(&self) -> (u8, usize) {
        match self {
            ExecutionStep::Belt(id) => (0, id.idx()),
            ExecutionStep::Node(GraphNode::Router(id)) => (1, id.idx()),
            ExecutionStep::Node(GraphNode::Factory(id)) => (2, id.idx()),
            ExecutionStep::Node(GraphNode::Storage(id)) => (3, id.idx()),
            ExecutionStep::Node(GraphNode::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            })) => {
                // Bit-pack station and slot IDs to avoid collision
                (4, (slot_bank_id.0 as usize) << 32 | slot_id.0 as usize)
            }
        }
    }
}
