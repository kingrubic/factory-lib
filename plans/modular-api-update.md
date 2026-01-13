# Modular API Update: Spatial-Agnostic Core

## Goal

Keep factory-core as a pure graph/dataflow engine that works for any spatial interpretation (2D grid, 3D open world, hex, abstract). Game-specific spatial logic lives in the game layer.

## Priority

**Priority 0**: Local client running full `World` simulation (single-player or host mode).

**Future**: Client-server architecture with authoritative server. The APIs designed here should support this without breaking changes.

---

## Status: Completed Work

### Phase 1: Power Node API ✅
**Status**: Implemented (commit 30d0f89)

Power networks use an abstract graph API where PowerNodes are connection points and PowerNetworks are computed as connected components:
- Added `PowerNodeId` and `PoweredEntityId` types
- PowerNodeGraph with BFS-based connected component algorithm
- World APIs for `add_power_node()`, `connect_power_nodes()`, `disconnect_power_nodes()`, `attach_to_power_node()`, `detach_from_power()`
- Auto-sync: Factory configs automatically update on topology changes (network merges/splits)
- Query APIs: `network_for_node()`, `network_for_entity()`, `nodes_in_network()`, `entities_on_node()`
- 13 comprehensive tests covering all scenarios

### Phase 2: Drone Coordinate System ✅
**Status**: Implemented (commit c5693f8)

Extended coordinates to 4D `(x, y, z, dimension)` with configurable cost functions:
- Added `distance_to()`, `linear_distance_to()`, `same_dimension()` to Coordinates
- Added `EnergyCostFn` and `TimeCostFn` types with default implementations
- DroneNetwork stores per-station coordinates and cost functions
- World APIs for `set_station_coords()`, `flight_energy_cost()`, `flight_time_cost()`
- Cross-dimension travel automatically uses warp mode
- Warp link tracking removed (unnecessary - dimension check is sufficient)

---

## Reference: Detailed Specifications

The sections below provide complete API specifications for both completed and planned features.

---

## Power Network: Abstract Graph API
**Status**: ✅ Implemented (Phase 1, commit 30d0f89)

### Implemented Model

Power is modeled as a graph of **PowerNodes**. Core computes **PowerNetworks** as connected components of this graph. Entities attach to nodes, not networks directly.

```
Game Layer                          Core
    │                                 │
    │  "Place pole at (10, 20, 5)"    │
    │          │                      │
    │          ▼                      │
    │  Compute spatial connections    │
    │          │                      │
    │          ▼                      │
    │  add_power_node() ─────────────►│ PowerNodeId(1)
    │  connect_power_nodes(1, 2) ────►│ (updates graph)
    │  attach_to_power_node(F3, 1) ──►│ (factory joins network)
    │                                 │
    │                                 │  Recompute connected components
    │                                 │  → PowerNetworkId assignments
```

### Core API

```rust
// In factory-core

impl World {
    // === Power Node Lifecycle ===

    /// Create an abstract power connection point.
    /// Returns a new node in its own singleton network.
    pub fn add_power_node(&mut self) -> PowerNodeId;

    /// Remove a power node and all its connections.
    /// Attached entities become unpowered.
    /// May cause network splits.
    pub fn remove_power_node(&mut self, id: PowerNodeId) -> Result<(), PowerNodeError>;

    // === Graph Connectivity ===

    /// Connect two power nodes. If they were in different networks,
    /// the networks merge (smaller into larger, or arbitrary if equal).
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId
    ) -> Result<ConnectionResult, PowerNodeError>;

    /// Disconnect two power nodes. May cause network to split into two.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId
    ) -> Result<DisconnectionResult, PowerNodeError>;

    // === Entity Attachment ===

    /// Attach a powered entity (factory, fuel generator) to a power node.
    /// Entity joins whatever network the node belongs to.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId
    ) -> Result<(), PowerNodeError>;

    /// Detach entity from power. Entity becomes unpowered.
    pub fn detach_from_power(&mut self, entity: PoweredEntityId);

    // === Queries ===

    /// Get which network a node currently belongs to.
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId>;

    /// Get which network an entity is currently on.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId>;

    /// Get all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> impl Iterator<Item = PowerNodeId>;

    /// Get all entities attached to a node.
    pub fn entities_on_node(&self, node: PowerNodeId) -> impl Iterator<Item = PoweredEntityId>;
}

pub enum PoweredEntityId {
    Factory(FactoryId),
    FuelGenerator(FuelGeneratorId),
}

pub struct ConnectionResult {
    /// If networks merged, this is the surviving network ID
    pub resulting_network: PowerNetworkId,
    /// If a network was absorbed, this is the old ID (now invalid)
    pub absorbed_network: Option<PowerNetworkId>,
}

pub struct DisconnectionResult {
    /// The network that node `a` now belongs to
    pub network_a: PowerNetworkId,
    /// The network that node `b` now belongs to (same as network_a if no split)
    pub network_b: PowerNetworkId,
    /// True if the disconnection caused a network split
    pub did_split: bool,
}

pub enum PowerNodeError {
    NodeNotFound(PowerNodeId),
    AlreadyConnected,
    NotConnected,
    EntityNotFound,
    EntityAlreadyAttached,
}
```

### Network ID Synchronization

When connections change, networks may merge or split. The `ConnectionResult` and `DisconnectionResult` provide this information so game layer can update its mappings.

For client-server (future): These results are included in `MutationApplied`:

```rust
pub struct MutationApplied {
    pub request_id: RequestId,
    pub tick: Ticks,
    pub id_mappings: IdMappings,

    // Power network topology changes
    pub power_network_changes: Vec<PowerNetworkChange>,

    // ... existing fields ...
}

pub enum PowerNetworkChange {
    /// A new network was created (from new isolated node)
    Created { network: PowerNetworkId, initial_node: PowerNodeId },
    /// Two networks merged
    Merged { absorbed: PowerNetworkId, into: PowerNetworkId },
    /// A network split into two
    Split { original: PowerNetworkId, new_network: PowerNetworkId },
    /// A network was destroyed (last node removed)
    Destroyed { network: PowerNetworkId },
}
```

For local client (priority 0): Just query `network_for_node()` after mutations.

---

## Drone Networks: Coordinate-Based Flight Costs
**Status**: ✅ Implemented (Phase 2, commit c5693f8)

### Implemented Model

Extend coordinates to **4D** `(x, y, z, d)` where `d` is the dimension ID. Core provides configurable **cost functions** and **time functions** for computing flight costs from coordinates.

```
(x, y, z, d)
     │
     ├─► Regular flight: Inter-dimension travel NOT possible
     └─► Warp flight: Inter-dimension travel allowed
```

### Coordinate System

```rust
/// 4D coordinate with dimension awareness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct Coordinates {
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub d: u16,  // Dimension ID
}

impl Coordinates {
    /// Euclidean distance within same dimension (ignoring d).
    pub fn distance_to(&self, other: &Self) -> f64 {
        let dx = (self.x - other.x) as f64;
        let dy = (self.y - other.y) as f64;
        let dz = (self.z - other.z) as f64;
        (dx * dx + dy * dy + dz * dz).sqrt()
    }

    /// Linear distance (Manhattan distance) within same dimension.
    pub fn linear_distance_to(&self, other: &Self) -> f64 {
        let dx = (self.x - other.x).abs() as f64;
        let dy = (self.y - other.y).abs() as f64;
        let dz = (self.z - other.z).abs() as f64;
        dx + dy + dz
    }

    pub fn same_dimension(&self, other: &Self) -> bool {
        self.d == other.d
    }
}
```

### Cost Functions

Game layer configures cost/time functions for drone networks:

```rust
/// Energy cost calculation for drone flights.
pub type EnergyCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy;

/// Time cost calculation for drone flights (in ticks).
pub type TimeCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32;

impl World {
    /// Set the energy cost function for a drone network.
    /// Default: linear distance * 100 energy per unit.
    pub fn set_energy_cost_fn(&mut self, network: DroneNetworkId, cost_fn: EnergyCostFn);

    /// Set the time cost function for a drone network.
    /// Default: euclidean distance / 10 (10 units per tick drone speed).
    pub fn set_time_cost_fn(&mut self, network: DroneNetworkId, time_fn: TimeCostFn);
}

/// Default energy cost: linear distance-based.
pub fn default_energy_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy {
    if is_warp {
        1000  // Fixed warp cost
    } else {
        if !from.same_dimension(to) {
            return Energy::MAX;  // Impossible without warp
        }
        (from.linear_distance_to(to) * 100.0) as Energy
    }
}

/// Default time cost: euclidean distance-based.
pub fn default_time_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32 {
    if is_warp {
        10  // Warp takes 10 ticks (not instant)
    } else {
        if !from.same_dimension(to) {
            return u32::MAX;  // Impossible without warp
        }
        (from.distance_to(to) / 10.0).ceil() as u32  // 10 units per tick speed
    }
}
```

### Core Storage

Stations store coordinates; cost functions compute on-demand:

```rust
pub struct DroneNetwork {
    // ... existing fields ...

    /// Coordinates for each station in this network.
    station_coords: HashMap<GlobalStationId, Coordinates>,

    /// Configurable cost functions.
    energy_cost_fn: EnergyCostFn,
    time_cost_fn: TimeCostFn,
}
```

### Core API

```rust
impl World {
    // === Station Coordinates ===

    /// Set the coordinates for a drone station.
    pub fn set_station_coords(
        &mut self,
        station: GlobalStationId,
        coords: Coordinates,
    );

    /// Get station coordinates.
    pub fn station_coords(&self, station: GlobalStationId) -> Option<Coordinates>;

    // === Flight Cost Queries ===

    /// Compute flight energy cost using configured cost function.
    pub fn flight_energy_cost(
        &self,
        from: GlobalStationId,
        to: GlobalStationId,
    ) -> Option<Energy>;

    /// Compute flight time cost using configured time function.
    pub fn flight_time_cost(
        &self,
        from: GlobalStationId,
        to: GlobalStationId,
    ) -> Option<u32>;
}
```

### Game Layer Usage

```rust
// Place stations with coordinates
fn place_station(game: &mut Game, position: Vec3, dimension: u16) -> GlobalStationId {
    let station_id = game.world.add_station(...);
    let coords = Coordinates {
        x: position.x as i32,
        y: position.y as i32,
        z: position.z as i32,
        d: dimension,
    };
    game.world.set_station_coords(station_id, coords);
    station_id
}

// Custom cost function for harsh environment
fn harsh_environment_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy {
    let base = default_energy_cost(from, to, is_warp);
    if from.d == HOSTILE_DIMENSION_ID || to.d == HOSTILE_DIMENSION_ID {
        base * 3  // Triple energy cost in hostile dimension
    } else {
        base
    }
}

game.world.set_energy_cost_fn(network_id, harsh_environment_cost);
```

### Flight Path Query

```rust
impl World {
    /// Find cheapest path between stations (Dijkstra on computed costs).
    /// Returns None if no path exists.
    pub fn find_flight_path(
        &self,
        from: GlobalStationId,
        to: GlobalStationId,
        cost_fn: impl Fn(Energy, u32) -> u64,  // Combine energy+time into single cost
    ) -> Option<FlightPath>;
}

pub struct FlightPath {
    pub hops: Vec<GlobalStationId>,
    pub total_ticks: u32,
    pub total_energy: Energy,
    pub uses_warp: bool,
}
```

---

## Protocol Updates

### Mutation Operations

```rust
pub enum MutationOp {
    // === Existing ===
    AddFactory { spec: FactorySpec },
    RemoveFactory { id: FactoryId },
    AddStorage { spec: StorageSpec },
    RemoveStorage { id: StorageId },
    AddRouter { spec: RouterSpec },
    RemoveRouter { id: RouterId },
    AddEdge { spec: EdgeSpec },
    RemoveBelt { id: BeltId },
    AddFuelGenerator { spec: FuelGeneratorSpec },
    RemoveFuelGenerator { id: FuelGeneratorId },

    // === Power Graph (new) ===
    AddPowerNode,
    RemovePowerNode { id: PowerNodeId },
    ConnectPowerNodes { a: PowerNodeId, b: PowerNodeId },
    DisconnectPowerNodes { a: PowerNodeId, b: PowerNodeId },
    AttachToPowerNode { entity: PoweredEntityId, node: PowerNodeId },
    DetachFromPower { entity: PoweredEntityId },

    // === Drone Coordinates (new) ===
    SetStationCoords {
        station: GlobalStationId,
        coords: Coordinates,
    },
}
```

### ID Mappings

```rust
pub struct IdMappings {
    pub factories: Vec<(u32, FactoryId)>,
    pub storages: Vec<(u32, StorageId)>,
    pub routers: Vec<(u32, RouterId)>,
    pub belts: Vec<(u32, BeltId)>,
    pub fuel_generators: Vec<(u32, FuelGeneratorId)>,
    pub power_nodes: Vec<(u32, PowerNodeId)>,  // New
}
```

---

## Local Client Architecture (Priority 0)

For single-player or host mode, the client runs the full `World` directly:

```
┌─────────────────────────────────────────────────────────────┐
│                      Game Application                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Game Layer                         │    │
│  │  - Spatial state (positions, paths, visuals)        │    │
│  │  - Input handling                                    │    │
│  │  - Computes power/drone connectivity from positions │    │
│  │  - Rendering                                         │    │
│  └──────────────────────┬──────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  factory-core                        │    │
│  │                    World                             │    │
│  │  - Segments, factories, belts, routers              │    │
│  │  - Power node graph → network computation           │    │
│  │  - Drone flight costs → pathfinding                 │    │
│  │  - Simulation execution                             │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### Typical Frame Loop

```rust
fn game_loop(game: &mut Game) {
    // 1. Process input → mutations
    if let Some(placement) = game.input.pending_pole_placement() {
        let node_id = game.world.add_power_node();
        game.poles.insert(node_id, Pole { position: placement.pos });

        // Connect to nearby poles
        for (other_id, other_pole) in &game.poles {
            if placement.pos.distance(other_pole.position) < CONNECT_RADIUS {
                let result = game.world.connect_power_nodes(node_id, *other_id);
                // Handle network merge if needed
            }
        }
    }

    // 2. Run simulation tick
    game.world.run();

    // 3. Query state for rendering
    for segment_id in game.world.segment_ids() {
        let segment = game.world.segment(segment_id);
        // Render factories, belts, items...
    }

    // 4. Query power for UI
    for network_id in game.world.power_network_ids() {
        let satisfaction = game.world.power_satisfaction(network_id);
        // Update power overlay UI
    }
}
```

---

## Future: Client-Server Extension Points

The design supports client-server without breaking changes:

| Aspect | Local Mode | Client-Server Mode |
|--------|------------|-------------------|
| Who runs `World` | Client | Server |
| Who computes power connectivity | Client game layer | Server game layer |
| Who sets flight costs | Client game layer | Server game layer |
| Mutation flow | Direct API calls | Send `MutationRequest`, receive `MutationApplied` |
| Network ID sync | Query after mutation | Receive in `MutationApplied.power_network_changes` |

The mutation operation types are the same - only the transport changes.

---

## Next Steps

### Phase 3: Protocol Integration (Future)
When adding client-server support:
1. Add power/drone mutation ops to protocol
2. Add `power_network_changes` to `MutationApplied`
3. Add power node graph to `SegmentSnapshot` / initial sync

---

## Open Questions

### Future Improvements

1. **Bulk operations**: Should there be `connect_power_nodes_batch` for efficiency when placing multiple poles at once? (Not currently implemented)

### Resolved

2. **Power node persistence** ✅: Yes, power nodes survive when all attached entities are removed. Only removed via explicit `remove_power_node()` call. (Resolved in Phase 1)

3. **Network ID stability** ✅: On merge, lower ID survives. On split, one component keeps original ID, other gets new higher ID. (Resolved in Phase 1)

4. **Cost function storage** ✅: Uses function pointers (`EnergyCostFn`, `TimeCostFn`) for maximum flexibility with default implementations provided. (Resolved in Phase 2)
