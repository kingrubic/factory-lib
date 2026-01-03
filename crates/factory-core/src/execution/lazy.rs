//! Lazy evaluation scheduling for factory components.
//!
//! This module provides sleep/wake state tracking and wake event queuing
//! to skip execution of idle components, improving simulation throughput.

use crate::logistics::{BeltId, RouterId};
use crate::production::FactoryId;
use crate::world::graph::GraphNode;
use factory_types::{NodeId, StorageId, Ticks};
use std::collections::BinaryHeap;

/// Identifies a component that can be woken by events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComponentId {
    /// Belt component.
    Belt(BeltId),
    /// Graph node (factory, storage, router, or station slot).
    Node(GraphNode),
}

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

impl From<FactoryId> for ComponentId {
    fn from(id: FactoryId) -> Self {
        ComponentId::Node(GraphNode::Factory(id))
    }
}

impl From<BeltId> for ComponentId {
    fn from(id: BeltId) -> Self {
        ComponentId::Belt(id)
    }
}

impl From<RouterId> for ComponentId {
    fn from(id: RouterId) -> Self {
        ComponentId::Node(GraphNode::Router(id))
    }
}

impl From<StorageId> for ComponentId {
    fn from(id: StorageId) -> Self {
        ComponentId::Node(GraphNode::Storage(id))
    }
}

impl From<NodeId> for ComponentId {
    fn from(node: NodeId) -> Self {
        ComponentId::Node(GraphNode::from(node))
    }
}

impl From<GraphNode> for ComponentId {
    fn from(node: GraphNode) -> Self {
        ComponentId::Node(node)
    }
}

/// Tracks lazy evaluation state for a component.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SleepState {
    /// If Some, component is sleeping until this tick (or wake event).
    pub wake_at_tick: Option<Ticks>,
    /// If true, component needs to run this tick (woken by event).
    pub is_awake: bool,
    /// The tick when state was last computed (for lazy observation).
    pub last_computed_tick: Ticks,
}

impl SleepState {
    /// Creates a new sleep state that starts awake.
    pub fn new() -> Self {
        Self {
            wake_at_tick: None,
            is_awake: true, // Start awake so first tick runs
            last_computed_tick: 0,
        }
    }

    /// Returns true if the component should run at the given tick.
    pub fn should_run(&self, current_tick: Ticks) -> bool {
        // Always run if explicitly woken by event
        if self.is_awake {
            return true;
        }

        // Run if we've reached the scheduled wake tick
        if let Some(wake_tick) = self.wake_at_tick {
            return current_tick >= wake_tick;
        }

        // No wake scheduled and not explicitly awake - stay sleeping
        false
    }

    /// Marks the component as awake (will run next tick).
    pub fn wake(&mut self) {
        self.is_awake = true;
    }

    /// Clears the awake flag after processing.
    pub fn clear_awake(&mut self) {
        self.is_awake = false;
    }

    /// Schedules a timed wake at the given tick.
    pub fn schedule_wake(&mut self, tick: Ticks) {
        self.wake_at_tick = Some(tick);
    }

    /// Clears any scheduled wake (component will wait for event).
    pub fn clear_scheduled_wake(&mut self) {
        self.wake_at_tick = None;
    }

    /// Updates last_computed_tick for lazy observation.
    pub fn mark_computed(&mut self, tick: Ticks) {
        self.last_computed_tick = tick;
    }
}

/// Events that wake sleeping components.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeEvent {
    /// Items arrived at a component (belt delivered to factory input, factory emitted output).
    ItemsArrived { target: ComponentId },
    /// Space became available at a component (downstream consumed items).
    SpaceAvailable { target: ComponentId },
    /// Item reached belt front (can be routed/consumed by downstream).
    ItemAtFront { belt: BeltId },
    /// Space opened at belt back (can accept items from upstream).
    SpaceAtBack { belt: BeltId },
    /// Network power was restored (satisfaction went from 0 to >0).
    /// Wake all factories bound to this network.
    NetworkPowerRestored {
        network: factory_types::PowerNetworkId,
    },
    /// Power became available for a station that was starving.
    StationPowerAvailable { station: factory_types::StationId },
}

/// Entry in the deferred wake queue, ordered by tick (min-heap).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DeferredWake {
    tick: Ticks,
    event: WakeEvent,
}

impl Ord for DeferredWake {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse order for min-heap (smallest tick first)
        other.tick.cmp(&self.tick)
    }
}

impl PartialOrd for DeferredWake {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Segment-local wake queue for processing wake events.
#[derive(Debug, Default)]
pub struct WakeQueue {
    /// Events to process this tick.
    pending: Vec<WakeEvent>,
    /// Deferred events for future ticks (min-heap by tick).
    deferred: BinaryHeap<DeferredWake>,
}

impl PartialEq for WakeQueue {
    fn eq(&self, other: &Self) -> bool {
        // Compare pending events (order matters)
        if self.pending != other.pending {
            return false;
        }

        // Compare deferred events (heap order doesn't matter, just contents)
        if self.deferred.len() != other.deferred.len() {
            return false;
        }

        // Convert both heaps to sorted vectors for comparison
        let mut self_deferred: Vec<_> = self.deferred.clone().into_sorted_vec();
        let mut other_deferred: Vec<_> = other.deferred.clone().into_sorted_vec();

        // Reverse because into_sorted_vec gives max-heap order (we use min-heap)
        self_deferred.reverse();
        other_deferred.reverse();

        self_deferred == other_deferred
    }
}

impl WakeQueue {
    /// Creates a new empty wake queue.
    pub fn new() -> Self {
        Self {
            pending: Vec::new(),
            deferred: BinaryHeap::new(),
        }
    }

    /// Pushes a wake event to be processed this tick.
    pub fn push(&mut self, event: WakeEvent) {
        self.pending.push(event);
    }

    /// Pushes a wake event to be processed at a future tick.
    pub fn push_deferred(&mut self, tick: Ticks, event: WakeEvent) {
        self.deferred.push(DeferredWake { tick, event });
    }

    /// Moves deferred events that are due to the pending queue.
    pub fn process_deferred(&mut self, current_tick: Ticks) {
        while let Some(deferred) = self.deferred.peek() {
            if deferred.tick <= current_tick {
                let deferred = self.deferred.pop().unwrap();
                self.pending.push(deferred.event);
            } else {
                break;
            }
        }
    }

    /// Drains and returns all pending events.
    pub fn drain_pending(&mut self) -> Vec<WakeEvent> {
        std::mem::take(&mut self.pending)
    }

    /// Returns the number of pending events.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Returns the number of deferred events.
    pub fn deferred_count(&self) -> usize {
        self.deferred.len()
    }

    /// Clears all pending and deferred events.
    pub fn clear(&mut self) {
        self.pending.clear();
        self.deferred.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sleep_state_starts_awake() {
        let state = SleepState::new();
        assert!(state.is_awake);
        assert!(state.should_run(0));
    }

    #[test]
    fn sleep_state_scheduled_wake() {
        let mut state = SleepState::new();
        state.clear_awake();
        state.schedule_wake(5);

        assert!(!state.should_run(3));
        assert!(!state.should_run(4));
        assert!(state.should_run(5));
        assert!(state.should_run(6));
    }

    #[test]
    fn sleep_state_event_wake_overrides_schedule() {
        let mut state = SleepState::new();
        state.clear_awake();
        state.schedule_wake(10);

        // Not yet at scheduled wake
        assert!(!state.should_run(5));

        // Event wake overrides
        state.wake();
        assert!(state.should_run(5));
    }

    #[test]
    fn wake_queue_pending_events() {
        let mut queue = WakeQueue::new();

        queue.push(WakeEvent::ItemAtFront {
            belt: BeltId::new(0, 0),
        });
        queue.push(WakeEvent::SpaceAtBack {
            belt: BeltId::new(1, 0),
        });

        assert_eq!(queue.pending_count(), 2);

        let events = queue.drain_pending();
        assert_eq!(events.len(), 2);
        assert_eq!(queue.pending_count(), 0);
    }

    #[test]
    fn wake_queue_deferred_events() {
        let mut queue = WakeQueue::new();

        queue.push_deferred(
            5,
            WakeEvent::ItemsArrived {
                target: ComponentId::Node(GraphNode::Factory(FactoryId::new(0, 0))),
            },
        );
        queue.push_deferred(
            3,
            WakeEvent::SpaceAvailable {
                target: ComponentId::Belt(BeltId::new(1, 0)),
            },
        );
        queue.push_deferred(
            7,
            WakeEvent::ItemAtFront {
                belt: BeltId::new(2, 0),
            },
        );

        // At tick 2, nothing is due
        queue.process_deferred(2);
        assert_eq!(queue.pending_count(), 0);

        // At tick 4, only the tick-3 event is due
        queue.process_deferred(4);
        assert_eq!(queue.pending_count(), 1);

        queue.drain_pending();

        // At tick 6, the tick-5 event is due
        queue.process_deferred(6);
        assert_eq!(queue.pending_count(), 1);

        queue.drain_pending();

        // At tick 10, the tick-7 event is due
        queue.process_deferred(10);
        assert_eq!(queue.pending_count(), 1);
    }
}
