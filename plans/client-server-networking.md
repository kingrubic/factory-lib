# Network Synchronization: Build Commands & State Sync

## Context

This prompt covers implementing the network synchronization layer for factory-lib's multiplayer architecture. The server is authoritative and simulates all segments. Clients simulate their own assigned segments locally to avoid per-tick network traffic. The challenge is handling mutations (building placement, recipe changes, etc.) when round-trip time far exceeds the 16ms tick interval (60 UPS).

### Existing Architecture

The codebase already has:

- **`factory-protocol`**: Wire format with `ServerTick`, `ServerWelcome`, `ClientHello`, `ClientTickAck`. Uses rkyv for zero-copy deserialization.
- **`factory-server`** (`FactorySubsystem`): Authoritative simulation. Owns a `World`, manages client state, lockstep tick advancement via `try_tick()` / `force_tick()`. Tracks per-client `acked_tick`.
- **`factory-client`** (`ClientSubsystem`): Owns a local `World` with assigned segments. State machine: `AwaitingWelcome → LoadingSegments → Running`. Processes `ClientInput` events, emits `ClientOutput` events. Transport-agnostic.
- **`factory-core`** (`World`, `Segment`): Deterministic simulation with lazy evaluation (sleep/wake scheduling). Segments have compiled mode for steady-state optimization. The mutation API (`segment.begin_mutation() → mutation.commit()`) supports atomic add/remove of factories, storages, routers, belts, and recipe changes.
- **Drone logistics**: Inter-segment item transport via drone networks. Flights are scheduled with explicit `arrival_tick` / `departure_tick`. The `DroneFlightSchedule` protocol message already handles cross-segment flight sync.

### Design Principles

1. **Server never waits on clients.** The server ticks at 60 UPS regardless of client state. Clients that fall behind catch up or get disconnected.
2. **Construction animations mask latency.** Every building has a `construction_duration` in ticks. The server applies "construction started" immediately and "building active" at `completion_tick`. This gives the network an entire construction window to propagate the command to all clients.
3. **Drone flights mask inter-segment latency.** Drones take many ticks to transit between segments. Like construction, this natural delay absorbs network latency. The `DroneFlightSchedule` already carries `arrival_tick`, so clients render the flight animation and apply the delivery at the deterministic tick.
4. **Unified broadcast, not separate ack.** The server broadcasts `CommandScheduled` to all clients. The originating client matches by `command_id` and treats it as an ack. Other clients treat it as a new event. One message type, one codepath.
5. **World-level state cloning for initial sync.** On connect, the server snapshots the full `World` state and sends it to the client. Segment-level granularity comes later.

---

## Phase 1: Protocol Messages

Extend `factory-protocol/src/lib.rs` with the following message types. All messages use rkyv serialization (derive `Archive`, `Deserialize`, `Serialize`).

### Client → Server

```rust
/// Client requests a mutation on a segment they observe.
///
/// The client does NOT apply this locally — it waits for the server's
/// CommandScheduled response before showing any simulation effects.
/// The client MAY show an immediate ghost/placeholder visual, but that
/// is purely cosmetic (handled by the game frontend, not factory-lib).
pub struct ClientCommandRequest {
    /// Client-local ID for matching the server's response.
    /// Monotonically increasing per client session.
    pub command_id: u64,
    /// Which segment to mutate.
    pub segment_id: SegmentId,
    /// The requested mutation.
    pub action: CommandAction,
}
```

`CommandAction` is an enum of all mutations a client can request. Start with building placement; expand later:

```rust
pub enum CommandAction {
    /// Place a new building (factory, storage, router, station).
    PlaceBuilding {
        /// Building type ID (maps to game content definitions).
        building_type: u32,
        /// World-space position for the building.
        position: Coordinates,
        /// Recipe to assign (if applicable). None for storages, routers, etc.
        recipe_id: Option<u32>,
        /// Belt connections to establish.
        /// Each entry: (belt_endpoint_from, belt_endpoint_to, belt_length, belt_speed)
        connections: Vec<ConnectionSpec>,
    },
    /// Remove an existing building.
    RemoveBuilding {
        /// The factory/storage/router to remove.
        target: BuildingRef,
        /// Whether to cascade-remove connected belts.
        cascade: bool,
    },
    /// Change a factory's recipe.
    ChangeRecipe {
        factory_id: FactoryId,
        new_recipe_id: u32,
    },
    // Future: PlaceBlueprint, SetPriority, ConfigureStation, etc.
}
```

`ConnectionSpec` and `BuildingRef` are new types in `factory-types` that abstract over the specific node types (factory, storage, router) for the wire format. Define them to carry enough information for the server to reconstruct the full `PendingEdgeSpec` / removal operation.

### Server → Client

```rust
/// Server confirms a command and schedules it for all clients.
///
/// Broadcast to ALL clients (originator + observers). The originator
/// matches by command_id; others treat command_id as opaque.
pub struct CommandScheduled {
    /// Echoed from the originating client's request.
    /// Other clients can ignore this field.
    pub command_id: u64,
    /// Which segment is being mutated.
    pub segment_id: SegmentId,
    /// The action being performed (same as the request, possibly normalized).
    pub action: CommandAction,
    /// Tick when construction begins (server's current tick at validation time).
    /// Clients should start the construction animation from this tick.
    pub start_tick: Ticks,
    /// Tick when the building becomes active in simulation.
    /// All clients apply the mutation atomically at this tick.
    pub completion_tick: Ticks,
}

/// Server rejects a client's command.
pub struct CommandRejected {
    /// Echoed from the client's request.
    pub command_id: u64,
    /// Why the command was rejected.
    pub reason: RejectReason,
}

pub enum RejectReason {
    /// Another building already occupies that space.
    CollisionConflict,
    /// Client doesn't have sufficient resources.
    InsufficientResources,
    /// Client doesn't have authority over this segment.
    Unauthorized,
    /// The referenced building no longer exists.
    TargetNotFound,
    /// Generic validation failure.
    Invalid(String),
}
```

### Server → Client (State Sync)

```rust
/// Full world state snapshot for initial sync or resync.
///
/// Sent on client connect (after ServerWelcome) and when a client
/// drifts beyond the resync threshold.
pub struct WorldSnapshot {
    /// The tick this snapshot represents.
    pub tick: Ticks,
    /// Serialized segment states.
    pub segments: Vec<SegmentSnapshot>,
    /// Power network states.
    pub power_networks: Vec<PowerNetworkSnapshot>,
    /// Drone network states (flight arrays, supplier caches).
    pub drone_networks: Vec<DroneNetworkSnapshot>,
    /// Fluid network states.
    pub fluid_networks: Vec<FluidNetworkSnapshot>,
    /// Pending construction commands that haven't completed yet.
    /// Client needs these to show in-progress construction animations.
    pub pending_constructions: Vec<PendingConstruction>,
}

pub struct SegmentSnapshot {
    pub segment_id: SegmentId,
    /// The full serialized segment. 
    /// Use rkyv bytes — the client deserializes into a Segment.
    pub data: Vec<u8>,
}

pub struct PendingConstruction {
    pub segment_id: SegmentId,
    pub action: CommandAction,
    pub start_tick: Ticks,
    pub completion_tick: Ticks,
}
```

### Extended ServerTick

The existing `ServerTick` needs to carry scheduled commands in addition to drone flights:

```rust
pub struct ServerTick {
    pub tick: Ticks,
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,
    /// Commands completing this tick. Clients apply these mutations
    /// atomically at this tick in their local simulation.
    pub completing_commands: Vec<CompletingCommand>,
    /// New commands scheduled this tick. Clients start construction
    /// animations and queue the mutation for completion_tick.
    pub new_commands: Vec<CommandScheduled>,
}

pub struct CompletingCommand {
    pub segment_id: SegmentId,
    pub action: CommandAction,
}
```

---

## Phase 2: Server-Side Command Processing

Extend `factory-server/src/lib.rs` (`FactorySubsystem`) with command handling.

### New State

```rust
pub struct FactorySubsystem {
    world: World,
    clients: HashMap<ClientHandle, ClientState>,
    /// Commands that have been validated and scheduled but not yet applied.
    /// Keyed by completion_tick for efficient per-tick processing.
    pending_commands: BTreeMap<Ticks, Vec<ScheduledCommand>>,
    /// Next command ID for server-side tracking.
    next_server_command_id: u64,
}

struct ScheduledCommand {
    /// Which client originated this (for ack routing).
    originator: ClientHandle,
    /// Client's command_id (echoed back).
    client_command_id: u64,
    segment_id: SegmentId,
    action: CommandAction,
    start_tick: Ticks,
    completion_tick: Ticks,
}
```

### New Input/Output Variants

```rust
pub enum FactoryInput {
    // ... existing variants ...
    
    /// Client requests a build command.
    ClientCommand {
        client: ClientHandle,
        command: ClientCommandRequest,
    },
}

pub enum FactoryOutput {
    // ... existing variants ...
    
    /// Broadcast a scheduled command to all clients.
    BroadcastCommand {
        command: CommandScheduled,
    },
    /// Reject a command back to the originating client.
    RejectCommand {
        client: ClientHandle,
        rejection: CommandRejected,
    },
}
```

### Command Validation & Scheduling Flow

When `FactoryInput::ClientCommand` is received:

1. **Authorization check**: Verify the client is assigned to the segment (or the segment is in their observable range).
2. **Validation**: Check collision, resources, etc. against the *current* server world state. This is important — validate against the live state, not a past state, because other commands may have been scheduled in the interim.
3. **Collision with pending commands**: Also check against `pending_commands` — if another build is pending at the same position, reject.
4. **Schedule**: Compute `completion_tick = current_tick + construction_duration(building_type)`. Insert into `pending_commands`.
5. **Broadcast**: Emit `BroadcastCommand` (all clients) or `RejectCommand` (originator only).

### Tick Execution with Pending Commands

In `execute_tick()`, before running `world.run()`:

1. Drain all entries from `pending_commands` where `key <= current_tick + 1` (the tick about to execute).
2. For each completing command, apply the mutation to the server's `World` via `world.mutate_segment()`. The mutation uses the existing `begin_mutation() → commit()` API.
3. Include the completing commands in the `ServerTick` broadcast so clients apply the same mutations at the same tick.

```rust
fn execute_tick(&mut self) -> Vec<FactoryOutput> {
    let next_tick = self.current_tick() + 1;
    
    // Collect commands completing this tick
    let completing = self.drain_completing_commands(next_tick);
    
    // Apply mutations to server world
    for cmd in &completing {
        self.apply_command_mutation(cmd);
    }
    
    // Run simulation
    self.world.run();
    
    // Build outputs
    let mut outputs = Vec::new();
    outputs.push(FactoryOutput::TickCompleted { tick: next_tick });
    
    // Send tick to each client with their relevant drone flights + commands
    for (handle, client_state) in &self.clients {
        outputs.push(FactoryOutput::SendTick {
            client: *handle,
            tick: next_tick,
            incoming_flights: self.collect_flights_for(client_state),
            completing_commands: completing.iter()
                .map(|c| CompletingCommand {
                    segment_id: c.segment_id,
                    action: c.action.clone(),
                })
                .collect(),
            new_commands: Vec::new(), // populated separately when commands are scheduled
        });
    }
    
    outputs
}
```

---

## Phase 3: Client-Side Command Handling

Extend `factory-client/src/lib.rs` (`ClientSubsystem`).

### New State

```rust
pub struct ClientSubsystem {
    world: World,
    services: ClientServices,
    state: ClientState,
    pending_segments: Vec<SegmentId>,
    /// Commands we've sent that haven't been acked/nacked yet.
    pending_requests: HashMap<u64, PendingRequest>,
    /// Commands the server has scheduled that haven't completed yet.
    /// Keyed by completion_tick for per-tick processing.
    scheduled_commands: BTreeMap<Ticks, Vec<CommandScheduled>>,
    /// Next command_id for outgoing requests.
    next_command_id: u64,
}

struct PendingRequest {
    command_id: u64,
    segment_id: SegmentId,
    action: CommandAction,
    /// Tick when the request was sent (for timeout detection).
    sent_at_tick: Ticks,
}
```

### New Input/Output Variants

```rust
pub enum ClientInput {
    // ... existing variants ...
    
    /// Server scheduled a command (broadcast to all clients).
    ReceiveCommandScheduled(CommandScheduled),
    /// Server rejected our command.
    ReceiveCommandRejected(CommandRejected),
    /// Full world state for initial load or resync.
    ReceiveWorldSnapshot(WorldSnapshot),
}

pub enum ClientOutput {
    // ... existing variants ...
    
    /// Send a build command to the server.
    SendCommand(ClientCommandRequest),
    /// A pending command was acked by the server. 
    /// Game frontend transitions ghost → construction animation.
    CommandAccepted {
        command_id: u64,
        start_tick: Ticks,
        completion_tick: Ticks,
    },
    /// A pending command was rejected by the server.
    /// Game frontend removes the ghost visual.
    CommandRejected {
        command_id: u64,
        reason: RejectReason,
    },
    /// A command completed — building is now active.
    /// Game frontend transitions construction animation → active building.
    CommandCompleted {
        segment_id: SegmentId,
        action: CommandAction,
    },
}
```

### Processing Flow

**On user build request** (called by game frontend):
1. Allocate `next_command_id`, create `PendingRequest`, emit `SendCommand`.
2. Game frontend shows a ghost visual (purely cosmetic, not in factory-lib).

**On `ReceiveCommandScheduled`**:
1. If `command_id` matches a `pending_requests` entry, remove it → emit `CommandAccepted`. (This is our command being acked.)
2. Insert into `scheduled_commands` keyed by `completion_tick`.
3. Game frontend starts construction animation.

**On `ReceiveCommandRejected`**:
1. Remove from `pending_requests` → emit `CommandRejected`.
2. Game frontend removes ghost.

**On tick** (inside the existing `tick()` method):
1. Before running `world.run()`, drain `scheduled_commands` for the current tick.
2. Apply each mutation to the local `World` via `world.mutate_segment()`.
3. Emit `CommandCompleted` for each.
4. Run `world.run()` as normal.

This ensures the local simulation applies mutations at exactly the same tick as the server. Determinism is maintained.

---

## Phase 4: World State Snapshot & Sync

### Serialization

Add a `snapshot()` method to `World` that produces a `WorldSnapshot`:

```rust
impl World {
    /// Creates a serializable snapshot of the entire world state.
    ///
    /// This is used for initial client sync and resync after drift.
    /// The snapshot captures the state at the current tick.
    pub fn snapshot(&self) -> WorldSnapshot {
        WorldSnapshot {
            tick: self.current_tick,
            segments: self.segments.iter().map(|(id, arc)| {
                let segment = arc.lock().unwrap();
                SegmentSnapshot {
                    segment_id: *id,
                    data: rkyv::to_bytes::<rkyv::rancor::Error>(&*segment)
                        .expect("segment serialization"),
                    .to_vec(),
                }
            }).collect(),
            power_networks: self.snapshot_power_networks(),
            drone_networks: self.snapshot_drone_networks(),
            fluid_networks: self.snapshot_fluid_networks(),
            pending_constructions: Vec::new(), // populated by server
        }
    }
}
```

**Important**: `Segment` currently doesn't derive `rkyv::Serialize`. This phase requires adding rkyv derives (or implementing manual serialization) to `Segment` and its constituent types. This is a significant but mechanical change — every SoA array, belt, factory state, router state, etc. needs rkyv derives.

Consider an incremental approach: start with a simpler serialization (e.g., `serde` + bincode for the initial implementation) and optimize to rkyv later. The `WorldSnapshot` struct uses `Vec<u8>` for segment data specifically to allow the serialization format to change without affecting the protocol.

### Client-Side Application

```rust
impl ClientSubsystem {
    /// Applies a full world snapshot, replacing all local state.
    ///
    /// Used for initial sync and resync after drift.
    fn apply_world_snapshot(&mut self, snapshot: WorldSnapshot) {
        // Clear existing state
        self.world = World::new();
        
        // Deserialize and add segments
        for seg_snap in snapshot.segments {
            let segment: Segment = deserialize_segment(&seg_snap.data);
            self.world.add_segment(segment).expect("segment add");
        }
        
        // Restore power, drone, fluid networks
        self.apply_power_snapshots(snapshot.power_networks);
        self.apply_drone_snapshots(snapshot.drone_networks);
        self.apply_fluid_snapshots(snapshot.fluid_networks);
        
        // Rebuild render caches for all segments
        self.services.rebuild_all_caches(&self.world);
        
        // Queue pending constructions
        for pc in snapshot.pending_constructions {
            self.scheduled_commands
                .entry(pc.completion_tick)
                .or_default()
                .push(CommandScheduled {
                    command_id: 0, // not our command
                    segment_id: pc.segment_id,
                    action: pc.action,
                    start_tick: pc.start_tick,
                    completion_tick: pc.completion_tick,
                });
        }
        
        // Sync to snapshot tick
        self.world.set_current_tick(snapshot.tick);
    }
}
```

### Connection Flow (Revised)

The existing `AwaitingWelcome → LoadingSegments → Running` state machine should be updated:

1. **`AwaitingWelcome`**: Client sends `ClientHello`. Server responds with `ServerWelcome` (segment assignments + initial tick).
2. **`LoadingWorldSnapshot`** (new state): Client waits for `WorldSnapshot`. This replaces the per-segment `LoadSegment` dance for networked mode. The snapshot contains everything at once.
3. **`Running`**: Client processes `ServerTick` messages and local ticks as before, plus the new command messages.

---

## Phase 5: Drift Detection & Resync

### Server-Side Drift Tracking

```rust
struct ClientState {
    assigned_segments: Vec<SegmentId>,
    acked_tick: Ticks,
    /// Track how far behind this client is.
    drift_ticks: u32,
    /// State for escalation tiers.
    sync_state: ClientSyncState,
}

enum ClientSyncState {
    /// Normal operation. Client is keeping up.
    Healthy,
    /// Client is behind but within tolerance. 
    /// Server continues without waiting.
    Drifting { since_tick: Ticks },
    /// Client needs a state snapshot to resync.
    NeedsResync,
    /// Client has been sent a snapshot, waiting for ack.
    AwaitingResyncAck { snapshot_tick: Ticks },
}
```

### Escalation Tiers

On each tick, the server checks each client's drift:

```rust
fn update_client_drift(&mut self, handle: ClientHandle) -> Option<FactoryOutput> {
    let client = self.clients.get_mut(&handle)?;
    let drift = self.world.current_tick().saturating_sub(client.acked_tick);
    client.drift_ticks = drift as u32;
    
    match client.sync_state {
        ClientSyncState::Healthy if drift > 30 => {
            // 0.5s behind — enter drifting state but don't intervene
            client.sync_state = ClientSyncState::Drifting { 
                since_tick: self.world.current_tick() 
            };
            None
        }
        ClientSyncState::Drifting { .. } if drift > 300 => {
            // 5s behind — needs resync
            client.sync_state = ClientSyncState::NeedsResync;
            let snapshot = self.create_snapshot_for_client(handle);
            client.sync_state = ClientSyncState::AwaitingResyncAck {
                snapshot_tick: self.world.current_tick(),
            };
            Some(FactoryOutput::SendWorldSnapshot {
                client: handle,
                snapshot,
            })
        }
        ClientSyncState::AwaitingResyncAck { snapshot_tick } 
            if self.world.current_tick() - snapshot_tick > 600 => {
            // 10s since resync sent, no ack — disconnect
            Some(FactoryOutput::DisconnectClient {
                client: handle,
                reason: "Resync timeout".into(),
            })
        }
        _ if drift <= 5 => {
            // Recovered
            client.sync_state = ClientSyncState::Healthy;
            None
        }
        _ => None,
    }
}
```

### Client-Side: Fast-Forward After Snapshot

When the client receives a `WorldSnapshot`, it may be behind the server's current tick. The client should fast-forward:

```rust
fn fast_forward_to(&mut self, target_tick: Ticks) {
    let current = self.world.current_tick();
    if target_tick <= current {
        return;
    }
    
    let ticks_to_skip = target_tick - current;
    
    // For small gaps, just run ticks normally
    if ticks_to_skip <= 60 {
        for _ in 0..ticks_to_skip {
            self.world.run();
        }
        return;
    }
    
    // For large gaps, leverage compiled execution.
    // Compile all segments, skip forward, then decompile.
    // The lazy evaluation system already handles "nothing happened" 
    // intervals efficiently — segments in steady state skip almost 
    // instantly via the compiled path.
    for _ in 0..ticks_to_skip {
        self.world.run();
    }
    // Note: The compiled execution optimization makes this cheaper
    // than it looks. Segments in steady state (most of them) skip
    // the full execution path. Profile and optimize if needed.
}
```

---

## Phase 6: Construction Duration Registry

The server needs to know construction durations per building type. This belongs in `factory-lib-private` (game-specific content), not in `factory-core`.

```rust
/// Registry of construction durations for each building type.
/// 
/// Lives in factory-lib-private alongside recipe/tech tree definitions.
pub struct ConstructionRegistry {
    /// Ticks required to construct each building type.
    durations: HashMap<u32, Ticks>,
    /// Default duration for unknown building types.
    default_duration: Ticks,
}

impl ConstructionRegistry {
    pub fn construction_duration(&self, building_type: u32) -> Ticks {
        self.durations.get(&building_type)
            .copied()
            .unwrap_or(self.default_duration)
    }
}
```

Typical durations at 60 UPS:
- Small belt segment: 30 ticks (0.5s)
- Basic machine (smelter, assembler): 120 ticks (2s)
- Advanced machine (chemical plant, refinery): 240 ticks (4s)
- Large structure (power plant, rocket silo): 600 ticks (10s)

These durations serve double duty: they're a game mechanic AND a latency absorption window. Even at 200ms RTT, a 0.5s construction time gives the network 2.5x the time it needs.

---

## Implementation Order

1. **Protocol messages** (`factory-protocol`): Add the new message types. Pure data, no logic. Write rkyv serialization roundtrip tests.
2. **Server command processing** (`factory-server`): Add `pending_commands`, validation, scheduling, and the drain-on-tick logic. Test with unit tests using `force_tick()`.
3. **Client command handling** (`factory-client`): Add the request/ack/complete flow. Test with synthetic `ClientInput` events.
4. **World snapshot serialization** (`factory-core`): Add rkyv derives to `Segment` and friends (or start with serde+bincode). Add `World::snapshot()` and `World::from_snapshot()`. Test roundtrip: create world → snapshot → restore → verify identical state.
5. **Drift detection** (`factory-server`): Add `ClientSyncState`, escalation tiers, and resync triggering. Test with simulated slow clients.
6. **Integration test**: Full server + 2 clients, one places a building, both see it complete at the same tick. Verify deterministic state match.

---

## Testing Strategy

### Unit Tests (per crate)

- **Protocol**: Serialization roundtrip for every message type. Verify rkyv archived access.
- **Server**: Command validation (accept valid, reject collision/unauthorized). Pending command drain at correct tick. Drift escalation state machine transitions.
- **Client**: Request → Ack → Complete flow. Request → Reject flow. Snapshot application replaces state correctly.

### Integration Tests (`factory-core/tests/`)

- **Deterministic command application**: Two `World` instances. Apply the same `CommandScheduled` at the same tick. Verify identical state after N ticks.
- **Snapshot roundtrip**: Build a complex world with factories, belts, power, drones. Snapshot → deserialize → run 100 ticks on both original and restored. Verify identical state.

### Multi-Client Simulation Test

Create a test harness that runs a `FactorySubsystem` (server) and two `ClientSubsystem` instances in the same process, passing messages between them via channels. Verify:
1. Client A places a building → both clients see it complete at the same tick
2. Client B's segment state matches the server's after construction completes
3. Simulated high-latency client triggers drift detection → resync → recovery

---

## Open Questions & Future Work

- **Segment-granularity snapshots**: Currently using world-level snapshots. For large worlds, segment-level delta sync would reduce bandwidth. Defer until world snapshots prove too expensive.
- **Command batching**: Multiple build commands in rapid succession could be batched into a single protocol message. Not needed for alpha.
- **Blueprint pasting**: A blueprint paste is just N `PlaceBuilding` commands. The server could accept a `PasteBlueprint` meta-command that applies atomically. Design this when blueprints are implemented.
- **Undo**: If a construction is in-progress and the player wants to cancel, the client sends a `CancelConstruction` command. The server removes it from `pending_commands` if it hasn't completed yet. Add this as a follow-up.
- **Authority transfer**: Currently clients can only mutate their assigned segments. Multi-player collaboration (both players building in the same segment) requires conflict resolution. Defer to post-alpha.