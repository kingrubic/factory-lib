//! Synchronous state machine for factory simulation.
//!
//! This crate provides `FactorySubsystem`, a pure synchronous API for running
//! factory simulation ticks. It is transport-agnostic - networking is handled
//! by the embedding application.
//!
//! # Usage
//!
//! ```ignore
//! let mut subsystem = FactorySubsystem::new(world);
//!
//! // Client connects (your networking layer handles this)
//! let outputs = subsystem.process(FactoryInput::AssignClient {
//!     client: ClientHandle(1),
//!     segments: vec![SegmentId::new(0, 0)],
//! });
//!
//! // Game loop
//! let outputs = subsystem.try_tick(); // or force_tick()
//! for output in outputs {
//!     match output {
//!         FactoryOutput::SendTick { client, .. } => { /* send via your network */ }
//!         FactoryOutput::TickCompleted { entities_to_sync, .. } => { /* update caches */ }
//!         _ => {}
//!     }
//! }
//! ```

use std::collections::HashMap;

use factory_core::world::World;
use factory_core::world::segment::EntitiesToSync;
use factory_protocol::DroneFlightSchedule;
use factory_types::{SegmentId, Ticks};
use tracing::{debug, info, warn};

/// Unique identifier for a connected client.
///
/// Game assigns these - factory subsystem doesn't care how clients are identified
/// by the transport layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientHandle(pub u64);

/// Input events processed by the factory subsystem.
#[derive(Debug, Clone)]
pub enum FactoryInput {
    /// Client acknowledged a tick.
    ClientTickAck { client: ClientHandle, tick: Ticks },
    /// Client disconnected.
    ClientDisconnected { client: ClientHandle },
    /// Assign segments to a client.
    AssignClient {
        client: ClientHandle,
        segments: Vec<SegmentId>,
    },
}

/// Output events produced by the factory subsystem.
#[derive(Debug, Clone)]
pub enum FactoryOutput {
    /// Send tick data to a client.
    SendTick {
        client: ClientHandle,
        tick: Ticks,
        incoming_flights: Vec<DroneFlightSchedule>,
    },
    /// Send welcome message to a newly assigned client.
    SendWelcome {
        client: ClientHandle,
        assigned_segments: Vec<SegmentId>,
        initial_tick: Ticks,
    },
    /// A tick has completed.
    TickCompleted {
        tick: Ticks,
        entities_to_sync: HashMap<SegmentId, EntitiesToSync>,
    },
}

/// Internal state for a connected client.
struct ClientState {
    /// Segments this client is responsible for.
    assigned_segments: Vec<SegmentId>,
    /// Last tick this client acknowledged.
    acked_tick: Ticks,
}

/// Synchronous factory simulation state machine.
///
/// This is the authoritative simulation subsystem. It manages the `World` and
/// coordinates tick advancement with connected clients via lockstep synchronization.
pub struct FactorySubsystem {
    /// The simulation world (authoritative state).
    world: World,
    /// Connected clients and their state.
    clients: HashMap<ClientHandle, ClientState>,
}

impl FactorySubsystem {
    /// Creates a new subsystem with the given world.
    pub fn new(world: World) -> Self {
        Self {
            world,
            clients: HashMap::new(),
        }
    }

    /// Creates an empty subsystem with a new world.
    pub fn empty() -> Self {
        Self::new(World::new())
    }

    /// Returns a reference to the world.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Returns a mutable reference to the world.
    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.world.current_tick()
    }

    /// Processes an input event and returns output events.
    pub fn process(&mut self, input: FactoryInput) -> Vec<FactoryOutput> {
        match input {
            FactoryInput::ClientTickAck { client, tick } => {
                self.handle_tick_ack(client, tick);
                vec![]
            }
            FactoryInput::ClientDisconnected { client } => {
                self.clients.remove(&client);
                info!("Client {:?} disconnected", client);
                vec![]
            }
            FactoryInput::AssignClient { client, segments } => {
                self.handle_assign_client(client, segments)
            }
        }
    }

    /// Attempts to advance the simulation by one tick.
    ///
    /// Returns empty if not all clients have acknowledged the current tick.
    /// Returns `TickCompleted` and `SendTick` outputs on success.
    pub fn try_tick(&mut self) -> Vec<FactoryOutput> {
        if !self.all_clients_ready() {
            debug!(
                "Waiting for client acks before tick {}",
                self.current_tick() + 1
            );
            return vec![];
        }
        self.execute_tick()
    }

    /// Forces a tick to advance regardless of client acknowledgments.
    ///
    /// Use this for single-player mode or when clients are considered optional.
    pub fn force_tick(&mut self) -> Vec<FactoryOutput> {
        self.execute_tick()
    }

    /// Returns whether all clients have acknowledged the current tick.
    ///
    /// Returns `true` if there are no clients (allows single-player mode).
    pub fn all_clients_ready(&self) -> bool {
        let current = self.current_tick();
        self.clients.values().all(|c| c.acked_tick >= current)
    }

    /// Returns the number of connected clients.
    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    /// Returns the segments assigned to a client.
    pub fn client_segments(&self, client: ClientHandle) -> Option<&[SegmentId]> {
        self.clients
            .get(&client)
            .map(|c| c.assigned_segments.as_slice())
    }

    /// Returns an iterator over all client handles.
    pub fn clients(&self) -> impl Iterator<Item = ClientHandle> + '_ {
        self.clients.keys().copied()
    }

    // === Private Implementation ===

    fn handle_tick_ack(&mut self, client: ClientHandle, tick: Ticks) {
        let current = self.current_tick();
        if let Some(state) = self.clients.get_mut(&client) {
            if tick == current {
                state.acked_tick = tick;
                debug!("Client {:?} acked tick {}", client, tick);
            } else {
                warn!(
                    "Client {:?} acked wrong tick: expected {}, got {}",
                    client, current, tick
                );
            }
        }
    }

    fn handle_assign_client(
        &mut self,
        client: ClientHandle,
        segments: Vec<SegmentId>,
    ) -> Vec<FactoryOutput> {
        let current = self.current_tick();

        info!("Client {:?} assigned {} segments", client, segments.len());

        self.clients.insert(
            client,
            ClientState {
                assigned_segments: segments.clone(),
                // Ready for next tick - they don't need to ack the current tick
                // since they're joining mid-stream
                acked_tick: current,
            },
        );

        vec![FactoryOutput::SendWelcome {
            client,
            assigned_segments: segments,
            initial_tick: current,
        }]
    }

    fn execute_tick(&mut self) -> Vec<FactoryOutput> {
        // Run the simulation
        let entities_to_sync = self.world.run();
        let current = self.current_tick();

        // Build outputs
        let mut outputs = Vec::with_capacity(self.clients.len() + 1);

        // SendTick for each client
        for (&client, state) in &self.clients {
            // TODO: Filter incoming flights to only those destined for this client's segments
            let incoming_flights = self.collect_incoming_flights(&state.assigned_segments);

            outputs.push(FactoryOutput::SendTick {
                client,
                tick: current,
                incoming_flights,
            });
        }

        // TickCompleted event (pushed last to avoid cloning entities_to_sync)
        outputs.push(FactoryOutput::TickCompleted {
            tick: current,
            entities_to_sync,
        });

        debug!("Tick {} complete", current);
        outputs
    }

    fn collect_incoming_flights(&self, _segments: &[SegmentId]) -> Vec<DroneFlightSchedule> {
        // TODO: Collect cross-segment drone flights destined for these segments
        // This requires iterating drone networks and finding flights where
        // destination_station.segment is in the client's segment list
        vec![]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_subsystem_starts_at_tick_zero() {
        let subsystem = FactorySubsystem::empty();
        assert_eq!(subsystem.current_tick(), 0);
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn all_clients_ready_with_no_clients() {
        let subsystem = FactorySubsystem::empty();
        assert!(subsystem.all_clients_ready());
    }

    #[test]
    fn assign_client_produces_welcome() {
        let mut subsystem = FactorySubsystem::empty();
        let outputs = subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![SegmentId::new(0, 0)],
        });

        assert_eq!(outputs.len(), 1);
        match &outputs[0] {
            FactoryOutput::SendWelcome {
                client,
                assigned_segments,
                initial_tick,
            } => {
                assert_eq!(*client, ClientHandle(1));
                assert_eq!(assigned_segments.len(), 1);
                assert_eq!(*initial_tick, 0);
            }
            _ => panic!("Expected SendWelcome"),
        }
    }

    #[test]
    fn try_tick_waits_for_ack() {
        let mut subsystem = FactorySubsystem::empty();

        // Add a client
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });

        // First tick works (client starts acked at current tick)
        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());

        // Now client hasn't acked the new tick
        let outputs = subsystem.try_tick();
        assert!(outputs.is_empty());

        // Ack and tick again
        subsystem.process(FactoryInput::ClientTickAck {
            client: ClientHandle(1),
            tick: subsystem.current_tick(),
        });
        let outputs = subsystem.try_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn force_tick_ignores_acks() {
        let mut subsystem = FactorySubsystem::empty();

        // Add a client that won't ack
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });

        // First tick
        subsystem.force_tick();

        // Force tick works even without ack
        let outputs = subsystem.force_tick();
        assert!(!outputs.is_empty());
    }

    #[test]
    fn client_disconnect_removes_state() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        assert_eq!(subsystem.client_count(), 1);

        subsystem.process(FactoryInput::ClientDisconnected {
            client: ClientHandle(1),
        });
        assert_eq!(subsystem.client_count(), 0);
    }

    #[test]
    fn tick_produces_outputs_for_each_client() {
        let mut subsystem = FactorySubsystem::empty();

        // Add two clients
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(2),
            segments: vec![],
        });

        let outputs = subsystem.try_tick();

        // Should have 1 TickCompleted + 2 SendTick
        assert_eq!(outputs.len(), 3);
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, FactoryOutput::TickCompleted { .. }))
        );
        assert_eq!(
            outputs
                .iter()
                .filter(|o| matches!(o, FactoryOutput::SendTick { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn client_segments_returns_assigned() {
        let mut subsystem = FactorySubsystem::empty();

        let segments = vec![SegmentId::new(0, 0), SegmentId::new(1, 0)];
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: segments.clone(),
        });

        assert_eq!(
            subsystem.client_segments(ClientHandle(1)),
            Some(segments.as_slice())
        );
        assert_eq!(subsystem.client_segments(ClientHandle(99)), None);
    }

    #[test]
    fn clients_iterator() {
        let mut subsystem = FactorySubsystem::empty();

        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(1),
            segments: vec![],
        });
        subsystem.process(FactoryInput::AssignClient {
            client: ClientHandle(2),
            segments: vec![],
        });

        let clients: Vec<_> = subsystem.clients().collect();
        assert_eq!(clients.len(), 2);
        assert!(clients.contains(&ClientHandle(1)));
        assert!(clients.contains(&ClientHandle(2)));
    }
}
