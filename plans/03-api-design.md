# Step 3: Client/Server API Design

## Goal
Solidify the World/Segment API surface for client/server implementation.

The server should use this API for all updates and interactions to the state. The server recieves update requests, and must apply them, and continue running the simulation. These changes have to be propagated to clients. Currently, clients just observe the server state and run their local sim.

## Design Decisions

| Decision | Choice |
|----------|--------|
| Thread Pool | Keep internal pool, expose configuration |
| Stable IDs | Already implemented via generation counters |
| Power Poles | Client-side or 3rd party defined logic |
| Mutation Authority | Server-only (clients send requests, server validates/applies) |
| Change Sync | Delta/event messages (mutation operations replayed on clients) |

Power poles require extra state to be maintained on the server for sync. We should plan how to integrate into our own core sync. The design should be aware that we will need to handle syncronizing and broadcating updates to other shared state that we do not manage. (Or defer that to the caller, but then we need to have our syncrhronization integrate with the caller.)

## Current API Summary

### World-Level APIs
```rust
impl World {
    // Construction
    pub fn new() -> Self;
    pub fn new_with_threads(thread_count: usize) -> Self;

    // Segment management
    pub fn add_segment(&mut self, segment: Segment) -> SegmentId;
    pub fn remove_segment(&mut self, id: SegmentId) -> Option<Vec<Stack>>;
    pub fn mutate_segment<F>(&mut self, id: SegmentId, f: F) -> Option<Result<CommitResult, MutationError>>;

    // Power networks
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId;
    pub fn power_satisfaction(&self, id: PowerNetworkId) -> u64;

    // Drone networks are out of scope - there is refactor in process
    // TODO: drone networks later. 

    // Cross-segment edges
    pub fn connect_segments(...) -> CrossSegmentEdgeId;
    pub fn disconnect_segments(edge_id: CrossSegmentEdgeId);

    // Execution
    pub fn run(&mut self);
}
```

### Segment Mutation APIs
```rust
impl SegmentMutation<'_> {
    // Factories
    pub fn add_factory(&mut self, spec: FactorySpec) -> PendingFactoryId;
    pub fn remove_factory(&mut self, id: FactoryId) -> &mut Self;

    // Storage
    pub fn add_storage(&mut self, spec: StorageSpec) -> PendingStorageId;
    pub fn remove_storage(&mut self, id: StorageId) -> &mut Self;

    // Belts/Edges
    pub fn add_edge(&mut self, spec: PendingEdgeSpec) -> PendingBeltId;
    pub fn remove_belt(&mut self, id: BeltId) -> &mut Self;

    // Routers
    pub fn add_router(&mut self, spec: RouterSpec) -> PendingRouterId;
    pub fn remove_router(&mut self, id: RouterId) -> &mut Self;

    // Fuel Generators (after Step 1)
    pub fn add_fuel_generator(&mut self, spec: FuelGeneratorSpec) -> PendingFuelGeneratorId;
    pub fn remove_fuel_generator(&mut self, id: FuelGeneratorId) -> &mut Self;

    // Commit
    pub fn commit(self) -> Result<CommitResult, MutationError>;
}
```

## Files to Review

| File | Purpose |
|------|---------|
| `crates/factory-core/src/world/orchestrator.rs` | World APIs |
| `crates/factory-core/src/world/mutation.rs` | Mutation APIs |
| `crates/factory-protocol/` | Existing network protocol |

---

## Server-Side Protocol Messages

### Mutation Request Types

New protocol messages for client → server mutation requests:

```rust
// Client requests topology change
pub struct MutationRequest {
    pub request_id: RequestId,      // Client-generated, for ack correlation
    pub segment_id: SegmentId,
    pub operations: Vec<MutationOp>,

    // Per-operation metadata (indexed parallel to operations)
    // Core protocol treats as opaque bytes; game layer encodes/decodes
    pub operation_metadata: Vec<Option<Vec<u8>>>,
}

pub enum MutationOp {
    AddFactory { spec: FactorySpec },
    AddStorage { spec: StorageSpec },
    AddRouter { spec: RouterSpec },
    AddEdge { spec: EdgeSpec },
    RemoveFactory { id: FactoryId, cascade: bool },
    RemoveStorage { id: StorageId, cascade: bool },
    RemoveRouter { id: RouterId, cascade: bool },
    RemoveBelt { id: BeltId },
}
```

### Server Response / Delta Messages

Server → client after applying mutations:

```rust
// Successful mutation result
pub struct MutationApplied {
    pub request_id: RequestId,
    pub tick: Ticks,                           // Tick when applied
    pub id_mappings: IdMappings,               // Pending → actual ID resolution
    pub item_loss: Option<ItemLossReport>,
}

pub struct IdMappings {
    pub factories: Vec<(u32, FactoryId)>,      // (pending_index, actual_id)
    pub storages: Vec<(u32, StorageId)>,
    pub routers: Vec<(u32, RouterId)>,
    pub belts: Vec<(u32, BeltId)>,
}

// Rejected mutation
pub struct MutationRejected {
    pub request_id: RequestId,
    pub error: MutationErrorKind,
}
```

### Broadcast Delta Messages

For non-requesting clients who observe changes:

```rust
// Broadcast to all clients observing this segment
pub struct SegmentDelta {
    pub segment_id: SegmentId,
    pub tick: Ticks,
    pub operations: Vec<AppliedOp>,
}

pub enum AppliedOp {
    FactoryAdded { id: FactoryId, spec: FactorySpec },
    StorageAdded { id: StorageId, spec: StorageSpec },
    RouterAdded { id: RouterId, spec: RouterSpec },
    EdgeAdded { belt_id: BeltId, from: NodeId, to: NodeId, ... },
    FactoryRemoved { id: FactoryId },
    StorageRemoved { id: StorageId },
    RouterRemoved { id: RouterId },
    BeltRemoved { id: BeltId },
}
```

### World API Additions for Server

```rust
impl World {
    // Apply validated mutation request
    pub fn apply_mutation_request(
        &mut self,
        request: &MutationRequest,
    ) -> Result<MutationApplied, MutationRejected>;

    // Query APIs for server state inspection
    pub fn segment_ids(&self) -> impl Iterator<Item = SegmentId>;
    pub fn power_network_ids(&self) -> impl Iterator<Item = PowerNetworkId>;

    // Snapshot for initial client sync
    pub fn snapshot_segment(&self, id: SegmentId) -> Option<SegmentSnapshot>;
}
```

---

## High-Level Client Architecture

### Component Overview

```
┌─────────────────────────────────────────────────────────────┐
│                     Game Engine (Bevy/Godot)                │
├─────────────────────────────────────────────────────────────┤
│                      factory-client                          │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐  │
│  │   Network   │  │    Local    │  │    State Query      │  │
│  │   Manager   │◄─┤  Simulation │◄─┤    Interface        │  │
│  └──────┬──────┘  └──────┬──────┘  └─────────────────────┘  │
│         │                │                                   │
│  ┌──────▼──────┐  ┌──────▼──────┐                           │
│  │  Protocol   │  │   Segment   │                           │
│  │  Codec      │  │   Cache     │                           │
│  └─────────────┘  └─────────────┘                           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼ QUIC
┌─────────────────┐
│  factory-server │
└─────────────────┘
```

### Core Client Components

| Component | Responsibility |
|-----------|----------------|
| **NetworkManager** | QUIC connection, message send/receive, reconnection |
| **LocalSimulation** | Runs assigned segments deterministically each tick |
| **SegmentCache** | Holds local copies of assigned segment state |
| **StateQuery** | Read-only queries for game engine (factories, belts, items) |
| **MutationQueue** | Buffers outgoing mutation requests, tracks pending responses |

### Client Data Flow

**Per-tick flow:**
1. Receive `ServerTick` with power satisfaction + drone flights
2. Apply external data to local segments
3. Run `segment.run()` for each assigned segment
4. Send `ClientTickAck`
5. Game engine queries `StateQuery` for rendering

**Mutation flow:**
1. Game engine calls `client.request_mutation(segment, ops)`
2. `MutationQueue` assigns `RequestId`, sends `MutationRequest`
3. Client continues simulation (optimistic or wait-for-ack, TBD)
4. Receive `MutationApplied` or `MutationRejected`
5. On success: resolve pending IDs, notify game engine
6. On reject: rollback or notify game engine of failure

**Delta receive flow:**
1. Receive `SegmentDelta` for observed segment
2. Apply operations to local segment cache
3. Trigger change notifications for game engine

### Client API Surface (High-Level)

```rust
// Main client handle
pub struct FactoryClient {
    // Connection
    pub fn connect(addr: SocketAddr, home_segment: SegmentId) -> Self;
    pub fn disconnect(&mut self);
    pub fn is_connected(&self) -> bool;

    // Tick processing
    pub fn poll(&mut self) -> Vec<ClientEvent>;  // Non-blocking
    pub fn current_tick(&self) -> Ticks;

    // Mutation requests
    pub fn request_mutation(&mut self, segment: SegmentId, ops: Vec<MutationOp>) -> RequestId;
    pub fn pending_requests(&self) -> &[RequestId];

    // State queries (read-only)
    pub fn segment(&self, id: SegmentId) -> Option<&SegmentView>;
    pub fn assigned_segments(&self) -> &[SegmentId];
}

// Events returned from poll()
pub enum ClientEvent {
    Connected { assigned_segments: Vec<SegmentId> },
    Disconnected { reason: DisconnectReason },
    TickCompleted { tick: Ticks },
    MutationApplied { request_id: RequestId, mappings: IdMappings },
    MutationRejected { request_id: RequestId, error: MutationErrorKind },
    SegmentChanged { segment_id: SegmentId },  // Delta applied
}
```

---

## Cross-Segment Edge Sync & Latency

### The Latency Problem

Cross-segment edges (belts connecting different segments) pose a synchronization challenge:

```
Client A (owns Segment 1)          Server              Client B (owns Segment 2)
        │                            │                          │
        │── items on belt ──────────►│                          │
        │                            │── sync edge state ──────►│
        │                            │                          │
        ▼ latency gap                ▼                          ▼
```

**Problem**: If a cross-segment belt is fast (e.g., 100 speed) and network latency is 50ms, items could:
- Accumulate at the edge faster than sync can propagate
- Cause visible "teleporting" when state catches up
- Break determinism if client simulates ahead of server

### Design Constraint: Edge Types by Speed Class

| Edge Type | Speed Constraint | Sync Strategy |
|-----------|------------------|---------------|
| **Cross-segment belts** | Must be "slow" (≤ 1 item/100ms) | Server-authoritative, 1-tick latency |
| **Drone ports** | Inherently slow (flight time >> latency) | Server schedules, client receives arrivals |
| **Logistics ports** | Bulk transfers, batched | Server-authoritative, async |

**Recommendation**: Enforce minimum `belt_length / belt_speed` ratio for cross-segment edges at `connect_segments()` validation time.

### Server-Authoritative Edge Execution

For cross-segment edges, only the server simulates the edge:

```rust
// Current: Both sides simulate locally (wave-based)
// Proposed: Server simulates edges, sends results

pub struct ServerTick {
    pub tick: Ticks,
    pub shared_power_satisfactions: Vec<(PowerNetworkId, u64)>,
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,

    // NEW: Cross-segment edge item arrivals
    pub edge_arrivals: Vec<EdgeArrival>,
}

pub struct EdgeArrival {
    pub to_segment: SegmentId,
    pub to_node: NodeId,
    pub to_input_idx: usize,
    pub items: Vec<Stack>,
}
```

**Client behavior**:
- Client does NOT simulate cross-segment edge sources (belts leaving their segment)
- Client receives `EdgeArrival` and injects items into destination buffers
- Items "disappear" from source and "appear" at destination with 1-tick server delay

### Cross-Segment API

```rust
impl World {
    // Existing
    pub fn connect_segments(
        from_segment: SegmentId,
        from_node: BufferedNodeId,
        from_output_idx: usize,
        to_segment: SegmentId,
        to_node: BufferedNodeId,
        to_input_idx: usize,
    ) -> Result<CrossSegmentEdgeId, CrossSegmentError>;

    // Validation should enforce:
    // - Source/dest are Factory or Storage (not Router)
    // - Implied belt meets minimum latency requirement
    // - No cycles in segment dependency graph

    pub fn disconnect_segments(edge_id: CrossSegmentEdgeId);

    // Query
    pub fn cross_segment_edges(&self) -> impl Iterator<Item = &CrossSegmentEdge>;
    pub fn edges_from_segment(&self, id: SegmentId) -> impl Iterator<Item = &CrossSegmentEdge>;
    pub fn edges_to_segment(&self, id: SegmentId) -> impl Iterator<Item = &CrossSegmentEdge>;
}
```

---

## Integration with 3rd-Party State

### Problem Statement

The core simulation (factory-core) is intentionally minimal—it tracks production, transport, and power but knows nothing about:

| Category | Examples | Why Core Doesn't Track |
|----------|----------|------------------------|
| **Spatial data** | Factory positions, belt paths, building footprints | Rendering concern, not simulation |
| **Visual state** | Models, colors, animations, LOD | Engine-specific |
| **Game entities** | Power poles, decorations, terrain, players | Game-specific logic |
| **Metadata** | Entity names, ownership, timestamps, labels | Application concern |

**The sync problem**: When Client A creates a factory at position (100, 50), how does Client B learn that position?

### Core ID → Game Data Mapping

The game engine maintains parallel data structures keyed by core IDs:

```rust
// Game engine state (not in factory-core)
struct GameWorld {
    // Core simulation (from factory-client)
    core: FactoryClient,

    // Spatial mapping: CoreId → Position
    factory_positions: HashMap<FactoryId, WorldPosition>,
    storage_positions: HashMap<StorageId, WorldPosition>,
    belt_paths: HashMap<BeltId, BeltPath>,  // Spline/waypoints

    // Visual state
    entity_visuals: HashMap<EntityId, VisualConfig>,

    // Game-specific entities (no core ID)
    power_poles: SlotMap<PowerPoleId, PowerPole>,
    decorations: SlotMap<DecorationId, Decoration>,
}
```

### Metadata Attachment on Mutations

When creating entities, attach game-specific metadata that travels with the mutation:

```rust
pub struct MutationRequest {
    pub request_id: RequestId,
    pub segment_id: SegmentId,
    pub operations: Vec<MutationOp>,

    // Per-operation metadata (indexed parallel to operations)
    // Core protocol treats as opaque bytes; game layer encodes/decodes
    pub operation_metadata: Vec<Option<Vec<u8>>>,
}

// Game layer encodes position into metadata
fn place_factory(client: &mut GameClient, pos: WorldPosition, spec: FactorySpec) {
    let metadata = rkyv::to_bytes(&FactoryPlacement { position: pos });
    client.request_mutation_with_metadata(
        segment,
        vec![MutationOp::AddFactory { spec }],
        vec![Some(metadata)],
    );
}
```

**Broadcast flow**:
1. Client A sends `MutationRequest` with position in metadata
2. Server applies mutation, gets `CommitResult` with ID mappings
3. Server broadcasts `MutationApplied` + metadata to all clients
4. Client B decodes metadata, associates position with new `FactoryId`

### Game-Specific Entities (Power Poles, etc.)

Entities that don't exist in core but affect it (power poles → power networks):

```rust
// Game-layer message types (parallel to core protocol)
pub struct GameStateUpdate {
    // Power pole changes
    pub power_poles_added: Vec<PowerPoleAdded>,
    pub power_poles_removed: Vec<PowerPoleId>,
    pub power_connections_changed: Vec<PowerConnectionDelta>,

    // Other game entities
    pub decorations_added: Vec<DecorationAdded>,
    ...
}

pub struct PowerPoleAdded {
    pub id: PowerPoleId,
    pub position: WorldPosition,
    pub connected_network: PowerNetworkId,  // References core network
}
```

**Coordination with core**:
1. Player places power pole → game creates `PowerPoleId`
2. Game determines which `PowerNetworkId` pole connects to (may create new network via `world.add_power_network()`)
3. Game broadcasts `PowerPoleAdded` alongside core's network change
4. All clients update both core state and game state atomically

### Sync Architecture Options

**Option A: Unified Protocol (Recommended)**

Single message combines core + game data:

```rust
pub struct ServerTick {
    // Core data (factory-protocol)
    pub tick: Ticks,
    pub shared_power_satisfactions: Vec<(PowerNetworkId, u64)>,
    pub incoming_drone_flights: Vec<DroneFlightSchedule>,
    pub edge_arrivals: Vec<EdgeArrival>,

    // Game data (opaque to core, defined by game layer)
    pub game_state_delta: Vec<u8>,
}
```

- Pro: Atomic sync, no coordination bugs
- Con: Core protocol aware of extension field (even if opaque)

**Option B: Parallel Channels**

Separate QUIC streams for core vs game state:

```
Client ──► Stream 0: CoreMutationRequest ──► Server
       ──► Stream 1: GameStateRequest   ──►

Server ──► Stream 0: ServerTick         ──► Client
       ──► Stream 1: GameStateUpdate    ──►
```

- Pro: Clean separation, core stays pure
- Con: Must coordinate ordering, potential desync

**Option C: Wrapper Server**

Game server embeds factory-server, intercepts all messages:

```rust
struct GameServer {
    core: FactoryServer,
    game_state: GameWorld,
}

impl GameServer {
    fn handle_request(&mut self, req: GameRequest) {
        match req {
            GameRequest::Mutation(m) => {
                let result = self.core.apply_mutation(&m.core);
                self.game_state.apply_metadata(&m.metadata, &result);
                self.broadcast_combined(result, m.metadata);
            }
            GameRequest::PlacePowerPole(p) => {
                // Game-only logic
            }
        }
    }
}
```

- Pro: Full control, can add game logic freely
- Con: More integration code

### Example: Factory Placement Flow

Complete flow for placing a factory with position:

```
┌─────────────┐                  ┌─────────────┐                  ┌─────────────┐
│  Client A   │                  │   Server    │                  │  Client B   │
└──────┬──────┘                  └──────┬──────┘                  └──────┬──────┘
       │                                │                                │
       │ Player clicks to place factory │                                │
       │ at position (100, 50)          │                                │
       │                                │                                │
       │ MutationRequest {              │                                │
       │   ops: [AddFactory{...}],      │                                │
       │   metadata: [Position(100,50)] │                                │
       │ }                              │                                │
       │───────────────────────────────►│                                │
       │                                │                                │
       │                                │ apply_mutation()               │
       │                                │ → FactoryId(idx=5, gen=1)      │
       │                                │                                │
       │                                │ store_position(FactoryId, pos) │
       │                                │                                │
       │ MutationApplied {              │ MutationApplied {              │
       │   factory_ids: [(0, Id(5,1))], │   factory_ids: [(0, Id(5,1))], │
       │   metadata: [Position(100,50)] │   metadata: [Position(100,50)] │
       │ }                              │ }                              │
       │◄───────────────────────────────│───────────────────────────────►│
       │                                │                                │
       │ associate(Id(5,1), (100,50))   │                                │ associate(Id(5,1), (100,50))
       │                                │                                │
```

### Power Network Topology

For power poles specifically:

| Responsibility | Owner |
|----------------|-------|
| Pole positions, connections, visuals | Game layer |
| Network creation/deletion | Game layer calls core API |
| Network satisfaction calculation | Core (factory-core) |
| Broadcasting pole state | Game layer |
| Broadcasting satisfaction | Core protocol |

```rust
// Game layer handles pole placement
fn place_power_pole(game: &mut GameWorld, pos: WorldPosition) {
    // Find or create network
    let network_id = game.find_nearby_network(pos)
        .unwrap_or_else(|| game.core.world().add_power_network(PowerNetwork::new()));

    // Create pole (game-only entity)
    let pole_id = game.power_poles.insert(PowerPole {
        position: pos,
        network: network_id,
    });

    // Broadcast to other clients
    game.broadcast(GameStateUpdate {
        power_poles_added: vec![PowerPoleAdded { id: pole_id, position: pos, network: network_id }],
        ..default()
    });
}
```

---

## Error Handling Patterns

### Mutation Error Categories

| Category | Example | Client Response |
|----------|---------|-----------------|
| **Validation** | Invalid node reference, duplicate connection | Show error, don't retry |
| **Conflict** | Node removed by another client | Refresh state, possibly retry |
| **Resource** | Server overloaded, segment locked | Retry with backoff |
| **Protocol** | Version mismatch, malformed message | Reconnect |

### Error Types

```rust
pub enum MutationErrorKind {
    // Validation errors (don't retry)
    NodeNotFound { node: NodeId },
    InvalidConnection { reason: String },
    SegmentNotAssigned { segment: SegmentId },

    // Conflict errors (refresh + maybe retry)
    StaleReference { expected_gen: u32, actual_gen: u32 },
    ConcurrentModification { conflicting_request: RequestId },

    // Resource errors (retry with backoff)
    SegmentLocked,
    ServerOverloaded,

    // Protocol errors (reconnect)
    ProtocolVersionMismatch { server: u32, client: u32 },
}
```

### Client Error Handling Flow

```
MutationRejected received
        │
        ├─► Validation error ──► Display to player, no retry
        │
        ├─► Conflict error ──► Request segment refresh
        │        │                      │
        │        └──────────────────────┴─► Optionally retry with fresh IDs
        │
        ├─► Resource error ──► Exponential backoff, retry
        │
        └─► Protocol error ──► Disconnect, notify player
```

### Generation Counters for Conflict Detection

All IDs include generation counters (already implemented):

```rust
pub struct FactoryId {
    pub index: u32,
    pub generation: u32,
}
```

**Usage**: When client sends mutation referencing `FactoryId { index: 5, generation: 2 }`:
- Server checks if factory at index 5 has generation 2
- If generation differs (factory was removed and slot reused), reject with `StaleReference`
- Client knows their local state is stale, requests refresh

---

## Questions to Resolve Later

1. **Optimistic mutations**: Should client apply mutations locally before server ack?
2. **Observer segments**: Can clients observe (read-only) segments they don't own?
3. **Reconnection**: How to resync state after disconnect (full snapshot vs delta replay)?
4. **Extension system**: Should we support caller-defined state, or keep sync minimal?
5. **Minimum edge latency**: What's the right threshold for cross-segment belt speed?
