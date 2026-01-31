# API Design: Spatial-Agnostic Core

This document consolidates the design and implementation status of factory-lib APIs.

## Design Philosophy

Factory-core is a pure graph/dataflow engine that works for any spatial interpretation (2D grid, 3D open world, hex, abstract). Game-specific spatial logic lives in the game layer.

**Priority**: Local client running full `World` simulation (single-player or host mode).

---

## Completed Work

### Cross-Segment Reference Types

Entity IDs are segment-local with `(index, generation)` for O(1) access. Cross-segment references are explicit `(SegmentId, LocalId)` tuples used by world-level systems.

**Types implemented** (in `factory-types`):
- `SegmentId` - with generation for stale segment detection
- `FactoryRef`, `StorageRef`, `BeltRef`, `RouterRef` - cross-segment entity references
- `StationRef` - cross-segment station reference (renamed from `GlobalStationId`)

**Key insight**: Cross-segment references are rare and enumerable. Only world-level orchestration systems (power networks, drone networks) need them.

```rust
// Segment-local (unchanged)
struct FactoryId { index: u32, generation: u32 }

// Cross-segment reference
struct FactoryRef { segment: SegmentId, local: FactoryId }
```

### Power Node Graph API

Power is modeled as a graph of **PowerNodes**. Core computes **PowerNetworks** as connected components. Entities attach to nodes, not networks directly.

**World APIs**:
```rust
impl World {
    // Node lifecycle
    pub fn add_power_node(&mut self) -> PowerNodeId;
    pub fn remove_power_node(&mut self, id: PowerNodeId) -> Result<...>;

    // Graph connectivity
    pub fn connect_power_nodes(&mut self, a: PowerNodeId, b: PowerNodeId) -> Result<ConnectionResult, ...>;
    pub fn disconnect_power_nodes(&mut self, a: PowerNodeId, b: PowerNodeId) -> Result<DisconnectionResult, ...>;

    // Entity attachment
    pub fn attach_to_power_node(&mut self, entity: PoweredEntityId, node: PowerNodeId) -> Result<...>;
    pub fn detach_from_power(&mut self, entity: PoweredEntityId) -> Result<...>;

    // Queries
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId>;
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId>;
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> impl Iterator<Item = PowerNodeId>;
    pub fn entities_on_node(&self, node: PowerNodeId) -> Vec<PoweredEntityId>;

    // Network stats
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power>;

    // Network mutation
    pub fn add_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Option<()>;
    pub fn remove_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Option<bool>;
}
```

**FactoryBuilder support**:
```rust
// Preferred for spatial grids
FactoryBuilder::processor(inputs, outputs, cycle)
    .with_power_node(energy_per_tick, node_id)

// Legacy (still works)
FactoryBuilder::processor(inputs, outputs, cycle)
    .with_power(energy_per_tick, network_id)
```

**PoweredEntityId** uses `FactoryRef` for O(1) segment lookup:
```rust
pub enum PoweredEntityId {
    Factory(FactoryRef),  // Cross-segment reference
    FuelGenerator(FuelGeneratorId),
}
```

### Factory Recipe Change API

Buffer management and recipe setting are independent operations. This gives the game
layer full control over when buffers are allocated/deallocated vs when recipes are set.

**Types**:
```rust
/// Result of resizing a factory's buffers.
pub struct BufferResizeResult {
    pub displaced_inputs: Vec<DisplacedStack>,
    pub displaced_outputs: Vec<DisplacedStack>,
    pub removed_inputs: Vec<ConnectionBufferId>,
    pub removed_outputs: Vec<ConnectionBufferId>,
    pub new_input_buffers: Vec<ConnectionBufferId>,
    pub new_output_buffers: Vec<ConnectionBufferId>,
}

/// Result of setting a recipe (displaced items from filter changes).
pub struct SetRecipeResult {
    pub displaced_inputs: Vec<DisplacedStack>,
    pub displaced_outputs: Vec<DisplacedStack>,
}

pub struct DisplacedStack {
    pub item_type: ItemType,
    pub count: u32,
    pub buffer_id: ConnectionBufferId,
}

pub struct BufferParams {
    pub item_limit: u16,
    pub output_stack_size: u16,
}
```

**FactoryArrays API** (low-level):
```rust
impl FactoryArrays {
    /// Allocates/deallocates buffers to reach target counts.
    pub fn resize_buffers(
        &mut self, id: FactoryId,
        target_inputs: usize, target_outputs: usize,
        buffers: &mut ConnectionBufferArrays, buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError>;

    /// Sets recipe, validates sufficient buffers, updates filters, displaces incompatible items.
    /// Works for both "no recipe → recipe" and "recipe → recipe" transitions.
    pub fn set_recipe(
        &mut self, id: FactoryId, recipe: Recipe, ticks_per_cycle: Ticks,
        buffers: &mut ConnectionBufferArrays, current_tick: Ticks,
    ) -> Result<SetRecipeResult, RecipeChangeError>;

    /// Clears recipe only. Does NOT touch buffers, filters, or items.
    pub fn clear_recipe(&mut self, id: FactoryId) -> Result<(), RecipeChangeError>;
}
```

**Segment API**:
```rust
impl Segment {
    pub fn resize_factory_buffers(
        &mut self, id: FactoryId,
        target_inputs: usize, target_outputs: usize,
        buffer_params: BufferParams,
    ) -> Result<BufferResizeResult, RecipeChangeError>;

    pub fn set_factory_recipe(
        &mut self, id: FactoryId, recipe: Recipe, ticks_per_cycle: Ticks,
    ) -> Result<SetRecipeResult, RecipeChangeError>;

    pub fn clear_factory_recipe(&mut self, id: FactoryId) -> Result<(), RecipeChangeError>;
}
```

**Key behaviors**:
- **Position-stable**: Buffer at slot N stays at slot N until removed
- **Same-type preservation**: Items stay if buffer type unchanged when setting recipe
- **Type change displaces**: Items returned to caller when buffer filter changes
- **Buffer resize is independent**: Resize buffers before or after setting recipe
- **Graph edge disconnect**: Removing buffers via resize disconnects graph edges referencing them
- **Cycle reset**: Factory cycle progress reset on recipe set/clear

**Example usage**:
```rust
// Change a smelter from iron->plate to copper->wire
let new_recipe = Recipe::new(
    vec![ItemBatch { item_type: COPPER, quantity: 1 }],
    vec![ItemBatch { item_type: WIRE, quantity: 1 }],
);

// Resize buffers if needed, then set recipe
let resize = segment.resize_factory_buffers(factory_id, 1, 1, BufferParams::default())?;
let set = segment.set_factory_recipe(factory_id, new_recipe, 100)?;

// Handle displaced items (return to player inventory, drop, etc.)
for stack in set.displaced_inputs.iter().chain(&set.displaced_outputs) {
    player_inventory.add(stack.item_type, stack.count);
}
```

### Drone Coordinate System

4D coordinates `(x, y, z, dimension)` with configurable cost functions.

**Types**:
```rust
pub struct Coordinates {
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub d: u16,  // Dimension ID
}

pub type EnergyCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy;
pub type TimeCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32;
```

**World APIs**:
```rust
impl World {
    pub fn set_station_coords(&mut self, station: StationRef, coords: Coordinates);
    pub fn station_coords(&self, station: StationRef) -> Option<Coordinates>;
    pub fn flight_energy_cost(&self, from: StationRef, to: StationRef) -> Option<Energy>;
    pub fn flight_time_cost(&self, from: StationRef, to: StationRef) -> Option<u32>;
    pub fn set_energy_cost_fn(&mut self, network: DroneNetworkId, cost_fn: EnergyCostFn);
    pub fn set_time_cost_fn(&mut self, network: DroneNetworkId, time_fn: TimeCostFn);
}
```

---

## Deferred Work

### World Mutation APIs Returning *Ref Types

Currently mutation APIs return segment-local IDs. For better ergonomics, they could return cross-segment refs:

```rust
// Future:
impl World {
    pub fn create_factory(...) -> FactoryRef;  // Currently returns FactoryId
    pub fn get_factory(&self, ref: FactoryRef) -> Option<...>;
}
```

**Why deferred**: Works fine with current approach. Can be added when needed.

### Protocol Integration

When adding client-server support, the protocol needs updates:

1. Add power/drone mutation ops to protocol messages
2. Add `power_network_changes` to `MutationApplied`
3. Add power node graph to `SegmentSnapshot` / initial sync

See [client-server-api-design.md](client-server-api-design.md) for detailed protocol design.

### Query Factories on Network

Given a `PowerNetworkId`, there's no direct way to query all factories consuming from it without iterating through all segments.

**Workaround**: Use the existing node-based approach:
```rust
let nodes = world.nodes_in_network(network_id);
for node in nodes {
    let entities = world.entities_on_node(node);
    // Extract factories from PoweredEntityId
}
```

**Why deferred**: Less common operation. Can be implemented manually if needed.

### Comprehensive Documentation Guide

Inline documentation exists, but a comprehensive guide explaining when to use each approach is still needed:
- Power node attachment vs direct network attachment
- Cross-segment refs vs segment-local IDs
- Examples showing both patterns

---

## Game Layer Responsibilities

The game layer handles all spatial concerns:

| Concern | Owner |
|---------|-------|
| Entity positions, paths, visuals | Game layer |
| Power pole connectivity (spatial) | Game layer computes, calls core API |
| Network satisfaction calculation | Core |
| Drone station coordinates | Game layer sets via `set_station_coords` |
| Flight cost computation | Core (using game-provided cost functions) |

**Typical game layer pattern**:
```rust
fn place_power_pole(game: &mut Game, pos: Vec3) {
    let node = game.world.add_power_node();
    game.poles.insert(node, Pole { position: pos });

    // Connect to nearby poles (game layer decides "nearby")
    for (other_id, other_pole) in &game.poles {
        if pos.distance(other_pole.position) < CONNECT_RADIUS {
            game.world.connect_power_nodes(node, *other_id);
        }
    }
}
```

---

## Type Summary

### Segment-Local IDs
- `FactoryId`, `StorageId`, `BeltId`, `RouterId` - simple `(index, generation)`
- `SegmentLocalStationId` - station within segment

### Cross-Segment References
- `FactoryRef`, `StorageRef`, `BeltRef`, `RouterRef`, `StationRef` - `(SegmentId, LocalId)`

### Power
- `PowerNodeId` - abstract connection point
- `PowerNetworkId` - computed connected component
- `PoweredEntityId` - entity that consumes power (uses `FactoryRef`)

### Drone
- `DroneNetworkId` - logistics network
- `StationRef` - cross-segment station reference
- `Coordinates` - 4D position
