//! Lazy evaluation scheduling for factory components.
//!
//! This module provides sleep/wake state tracking to skip execution of idle
//! components, improving simulation throughput.
//!
//! Components schedule wakes for future ticks via `wake_at_tick`. All wakes
//! are deferred to the next tick - there are no same-tick wakes. This ensures:
//! 1. The work set for each tick is known before execution starts
//! 2. Items propagate at a consistent speed regardless of topology
//! 3. No "teleportation" through belt→storage→belt chains

use crate::logistics::BeltId;
use crate::world::graph::GraphNode;
use factory_types::Ticks;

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
            ExecutionStep::Node(GraphNode::StationSlot(station_id, slot_id)) => {
                // Combine station and slot for unique ordering
                (4, station_id.local_id.0 as usize * 1000 + slot_id.0)
            }
        }
    }
}

/// Tracks lazy evaluation state for a component.
///
/// Components are scheduled to run at specific ticks via `wake_at_tick`.
/// There is no same-tick wake mechanism - all wakes are deferred to future ticks.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SleepState {
    /// If Some, component should run at this tick.
    pub wake_at_tick: Option<Ticks>,
    /// The tick when state was last computed (for lazy observation).
    pub last_computed_tick: Ticks,
}

impl SleepState {
    /// Creates a new sleep state scheduled to run at tick 1.
    pub fn new() -> Self {
        Self {
            wake_at_tick: Some(1),
            last_computed_tick: 0,
        }
    }

    /// Creates a sleeping state with no scheduled wake.
    pub fn sleeping() -> Self {
        Self {
            wake_at_tick: None,
            last_computed_tick: 0,
        }
    }

    /// Returns true if the component should run at the given tick.
    pub fn should_run(&self, current_tick: Ticks) -> bool {
        self.wake_at_tick.is_some_and(|t| t <= current_tick)
    }

    /// Schedules the component to run at the given tick.
    /// If already scheduled for an earlier tick, keeps the earlier wake.
    pub fn wake(&mut self, tick: Ticks) {
        match self.wake_at_tick {
            Some(existing) if existing <= tick => {} // Keep earlier wake
            _ => self.wake_at_tick = Some(tick),
        }
    }

    /// Clears any scheduled wake (component will wait until woken).
    pub fn clear_wake(&mut self) {
        self.wake_at_tick = None;
    }

    /// Updates last_computed_tick for lazy observation.
    pub fn mark_computed(&mut self, tick: Ticks) {
        self.last_computed_tick = tick;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sleep_state_new_runs_at_tick_1() {
        let state = SleepState::new();
        assert!(!state.should_run(0));
        assert!(state.should_run(1));
        assert!(state.should_run(2));
    }

    #[test]
    fn sleep_state_sleeping_never_runs() {
        let state = SleepState::sleeping();
        assert!(!state.should_run(0));
        assert!(!state.should_run(100));
    }

    #[test]
    fn sleep_state_scheduled_wake() {
        let mut state = SleepState::sleeping();
        state.wake(5);

        assert!(!state.should_run(3));
        assert!(!state.should_run(4));
        assert!(state.should_run(5));
        assert!(state.should_run(6));
    }

    #[test]
    fn sleep_state_keeps_earlier_wake() {
        let mut state = SleepState::sleeping();
        state.wake(5);
        state.wake(10); // Should be ignored - 5 is earlier

        assert!(state.should_run(5));
        assert_eq!(state.wake_at_tick, Some(5));
    }

    #[test]
    fn sleep_state_accepts_earlier_wake() {
        let mut state = SleepState::sleeping();
        state.wake(10);
        state.wake(5); // Should replace - 5 is earlier

        assert!(!state.should_run(4));
        assert!(state.should_run(5));
        assert_eq!(state.wake_at_tick, Some(5));
    }

    #[test]
    fn sleep_state_clear_wake() {
        let mut state = SleepState::new();
        assert!(state.should_run(1));

        state.clear_wake();
        assert!(!state.should_run(1));
        assert!(!state.should_run(100));
    }
}
